from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.cast import read_date, write_date
from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import marked, period_of
from fryer.core.days import day_of
from fryer.core.declaration import Column, DType
from fryer.core.frozen import FrozenModel
from fryer.core.months import MONTH_NAMES
from fryer.core.period_marks import declared_marks
from fryer.core.sheet_layout import PERIOD_CELLS

if TYPE_CHECKING:
    from collections.abc import Iterable
    from datetime import date

    from fryer.core.declaration import Table
    from fryer.core.period_marks import PeriodMark

# Each month's name in full or as %b writes it, its first three letters, in
# any case, by how %b writes it
ABBREVIATED = 3
NAMED = {
    written.upper(): name[:ABBREVIATED]
    for name in MONTH_NAMES
    for written in (name, name[:ABBREVIATED])
}
# What parts a period's words
SPACE = " "
# Beside a column of dates read by a time_format, as Jan 2012 by %b %Y, the
# column the reader adds on every build: the day a date cell gives, as
# 2025-07-15, where it is not the first day of the period it falls in, Jul
# 2025, which the owners decided on 2026-12-31 is read as that period, its
# day kept as published, so nothing the publisher says is lost and the key
# the period has does not move; empty where the cell names the period, in
# words or as its first day. The table declares it as the reader writes it,
# a date in ISO 8601 read by its own name and nothing else, so a table that
# leaves it out or declares it otherwise fails every build, a day or none,
# not the first release that writes a day
PUBLISHED_DAY = "published_day"
DAY_DECLARED = Column(dtype=DType.DATE)


class PeriodCell(FrozenModel):
    # A cell of a column of periods as its column's cast is to read it: the
    # period it names, and, where it is a date on another day than the first
    # of that period, the day, in ISO 8601, as the reader writes a date cell
    period: str
    day: str | None


def period_cells(*, table: Table, raw: pl.LazyFrame, column: str) -> pl.LazyFrame:
    """Read each cell of a declared column of periods as the period it names.

    As people write periods, so one time_format reads every cell: less the
    notes in square brackets after it, as a period's header cell is read, so
    a month a release marks revised or provisional, as Aug 2026 [r], or gives
    a note, as Sep 2026 [note 5], is the month the release before gave
    unmarked, and a cell whose brackets are not notes after its period fails
    the build; and with each word that names a month, in capitals or in
    full, as JAN or June, written as %b writes it, Jan or Jun, so a table that
    writes June and July in full, or every month in capitals, reads by %b.
    In a column of dates with a time_format, a date, as the reader writes a
    date cell, 2025-07-01, is written as the time_format writes it, Jul 2025,
    so a table that writes a month or two as dates among months written as
    text reads by one; and the reader adds a column beside it, published_day,
    which keeps the day of a date that is not the first day of the period it
    falls in, as 2025-07-15 is not of Jul 2025, and is empty elsewhere, so a
    date of any day builds as the period it falls in, nothing of it lost, and
    the key of a period a release writes as a day does not move. Where the
    table declares the column of a period's mark, marked_revised for [r] or
    marked_provisional for [p], the reader adds it beside the column too,
    true where the cell gives the mark among its notes, as Aug 2026 [r] does,
    so every figure of the row's period is marked, and false elsewhere. Any
    other text is left as it is, for the column's cast to read or refuse.
    """
    # Its own time_format, where it is a column of dates; none for a column of
    # ISO dates, in which a date stands as it is, or of another dtype, whose
    # cast refuses one, so no day is added beside either
    declared = table.columns[column]
    time_format = declared.time_format if declared.dtype == DType.DATE else None
    if time_format is not None and table.columns.get(PUBLISHED_DAY) != DAY_DECLARED:
        msg = (
            f"params.{PERIOD_CELLS} adds {PUBLISHED_DAY} beside {column}, a column"
            " of dates read by a time_format, the day a date cell gives where it"
            " is not the first day of the period it falls in, so the table"
            ' declares it as dtype = "date" and nothing else, read by its own name'
            " in ISO 8601, as the reader writes it"
        )
        raise CleanError(msg)
    marks = declared_marks(table=table)
    added = [
        *([PUBLISHED_DAY] if time_format is not None else []),
        *(mark.column for mark in marks),
    ]
    present = raw.collect_schema().names()
    # A header cell of the name of one it adds would be read in its place,
    # and lost
    clashing = [name for name in added if name in present]
    if clashing:
        msg = (
            f"the table's header has {clashing[0]}, the name of the column"
            f" params.{PERIOD_CELLS} adds beside {column}"
        )
        raise CleanError(msg)
    # By whichever of the column's names the header has; one it has none of is
    # missing, which clean_table refuses, as it does any declared column
    # missing. Each text once, in the sheet's order, as a column of periods
    # repeats them, so the first cell refused is the first on the sheet
    read = raw
    for header in (name for name in table.read_names()[column] if name in present):
        texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
        cells = {
            text: _cell(text=text, header=header, time_format=time_format)
            for text in texts.collect().to_series()
        }
        periods = {text: cell.period for text, cell in cells.items()}
        replaced = [
            pl.col(header).replace_strict(periods),
            *(_marked(header=header, texts=cells, mark=mark) for mark in marks),
        ]
        if time_format is not None:
            days = {text: cell.day for text, cell in cells.items()}
            replaced.append(
                pl.col(header)
                .replace_strict(days, return_dtype=pl.String)
                .alias(PUBLISHED_DAY)
            )
        # Each from the cell as the sheet gives it, in one step
        read = read.with_columns(replaced)
    return read


def _marked(*, header: str, texts: Iterable[str], mark: PeriodMark) -> pl.Expr:
    # Whether each cell gives the mark, in its column, read from the cell as
    # the sheet gives it, once period_of has read each
    flags = {text: marked(text=text, mark=mark) for text in texts}
    return (
        pl.col(header).replace_strict(flags, return_dtype=pl.String).alias(mark.column)
    )


def _cell(*, text: str, header: str, time_format: str | None) -> PeriodCell:
    period = period_of(text=text, holder=f"column {header}")
    day = day_of(text=period)
    if day is not None and time_format is not None:
        return _dated(day=day, time_format=time_format)
    named = SPACE.join(NAMED.get(word.upper(), word) for word in period.split(SPACE))
    return PeriodCell(period=named, day=None)


def _dated(*, day: date, time_format: str) -> PeriodCell:
    # Written by the time_format as the cast writes a date back, and read back
    # as the cast reads one, so the period is what the cast reads; where that
    # is another date, the date is not the first day of what the time_format
    # writes, as 2025-07-15 by %b %Y, so its day is kept beside it
    written = pl.select(write_date(value=pl.lit(day), time_format=time_format)).item()
    first = pl.select(read_date(text=pl.lit(written), time_format=time_format)).item()
    return PeriodCell(period=written, day=None if first == day else day.isoformat())
