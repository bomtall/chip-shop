from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import period_of
from fryer.core.declaration import DType
from fryer.core.months import MONTH_NAMES

if TYPE_CHECKING:
    from fryer.core.declaration import Table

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
    text reads by one; a date that is not the first day of the period it
    falls in, as 2025-07-15 is not of Jul 2025, names a day, not a period,
    and fails the build. Any other text is left as it is, for the column's
    cast to read or refuse.
    """
    # By whichever of the column's names the header has; one it has none of is
    # missing, which clean_table refuses, as it does any declared column
    # missing. Each text once, in the sheet's order, as a column of periods
    # repeats them, so the first cell refused is the first on the sheet
    declared = table.columns[column]
    time_format = declared.time_format if declared.dtype == DType.DATE else None
    present = raw.collect_schema().names()
    read = raw
    for header in (name for name in table.read_names()[column] if name in present):
        texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
        periods = {
            text: _period(text=text, header=header, time_format=time_format)
            for text in texts.collect().to_series()
        }
        read = read.with_columns(pl.col(header).replace_strict(periods))
    return read


def _period(*, text: str, header: str, time_format: str | None) -> str:
    period = period_of(text=text, holder=f"column {header}")
    day = _day(text=period)
    if day is not None and time_format is not None:
        return _dated(day=day, header=header, time_format=time_format)
    return SPACE.join(NAMED.get(word.upper(), word) for word in period.split(SPACE))


def _day(*, text: str) -> date | None:
    # The date of a cell the reader writes as one, in ISO 8601; a round trip
    # refuses what fromisoformat() lets through, such as 20250701
    try:
        day = date.fromisoformat(text)
    except ValueError:
        return None
    return day if day.isoformat() == text else None


def _dated(*, day: date, header: str, time_format: str) -> str:
    # Written by the time_format as the cast writes a date back, at midnight,
    # and read back by it as the cast reads one, so a date that is not the
    # first day of what the time_format writes, as 2025-07-15 by %b %Y, fails
    # the build rather than read as that period's first day
    written = pl.Series([day]).cast(pl.Datetime("us")).dt.to_string(time_format)
    first = written.str.to_date(format=time_format, strict=True, exact=True)
    if first.item() != day:
        msg = (
            f"column {header} has a date {day}, which is not the first day of the"
            f" period it falls in, {written.item()}"
        )
        raise CleanError(msg)
    return written.item()
