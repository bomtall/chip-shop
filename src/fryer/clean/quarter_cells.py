from itertools import pairwise
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.clean.period_cells import SPACE
from fryer.clean.rolling_periods import MONTHS, ascii_digits
from fryer.clean.sheet_periods import (
    NOTE_CLOSES,
    NOTE_OPENS,
    UNIT_CLOSES,
    UNIT_OPENS,
    WRITTEN,
)
from fryer.core.frozen import FrozenModel
from fryer.core.period_marks import PERIOD_MARKS, PeriodMark, declared_marks
from fryer.core.quarter_cells import QUARTER_CELLS, QUARTERS_FROM

if TYPE_CHECKING:
    from fryer.core.declaration import Table
    from fryer.core.quarter_cells import QuarterCells

# How many months a quarter runs over, so each ends that many months after
# the one before it, in March, June, September or December
QUARTER_MONTHS = 3
# How many digits of its year a cell gives, the last two, and the years they
# leave unsaid, a century's
YEAR_DIGITS = 2
CENTURY = 100
# Each mark a quarter may be given, in round brackets, as (r), where a
# period's header or another sheet's cells write it in square ones, [r]
ROUND_MARKS = {
    mark.note.replace(NOTE_OPENS, UNIT_OPENS).replace(NOTE_CLOSES, UNIT_CLOSES): mark
    for mark in PERIOD_MARKS
}
# A quarter as a refusal shows it
EXAMPLE = "Mar 19 (r) 4"


class QuarterCell(FrozenModel):
    # A cell of a column of quarters: its text, notes and all, the month its
    # quarter ends in, as %b writes it, the number its year's last two digits
    # write, and the mark it gives, if any
    written: str
    month: str
    digits: int
    mark: PeriodMark | None


class Quarter(FrozenModel):
    # A cell read as its quarter: the cell, and the month its quarter ends in,
    # counted from January of year 0, so the quarter after it ends three more
    cell: QuarterCell
    ends: int

    def period(self) -> str:
        # As the table declares its column's time_format, %b %Y
        return f"{self.cell.month}{SPACE}{self.ends // len(MONTHS)}"


def quarter_cells(
    *, table: Table, raw: pl.LazyFrame, quarters: QuarterCells
) -> pl.LazyFrame:
    """Read each cell of a declared column of quarters as the quarter it names.

    As the ONS's workforce jobs give each quarter: by its last month, as %b
    writes it, then a space and the last two digits of its year, as Jun 59
    for the quarter to June 1959; then, if any, the number of a note run on
    after them, as Mar 193 gives note 3, or a space and a mark in round
    brackets, (r) revised or (p) provisional, then, if any, a space and a
    note's number, as Mar 19 (r) 4. Each is read as its last month and its
    year in full, as %b %Y writes them, Mar 2019, less its note's number and
    its mark, as the notes after a period are left out, so a quarter a
    release marks or notes otherwise keeps its key. A cell of any other form
    fails the build rather than being read as a quarter it is not; an empty
    cell stays empty, for the validators to hold back its key.

    The century of the first cell's two digits is that of the year the source
    gives, and each cell below is a quarter on from the one above it, oldest
    first, as the sheets give them, so its year in full follows from the
    first, a century turning where its two digits fall from 99 to 00. A first
    cell of another year fails the build, as a release that starts its column
    otherwise, so no two digits are read in the wrong century; so does a
    quarter that does not follow the one above it, as one dropped or
    repeated, rather than move the quarters below it to another key, or a
    year written in full, as Dec 1998, whose last two digits read as a note's
    number after 19. Where the table declares the column of a mark,
    marked_revised for (r) or marked_provisional for (p), the reader adds it
    beside the column, true where the cell gives the mark and false
    elsewhere, so every figure of the row's quarter is marked.
    """
    marks = declared_marks(table=table)
    present = raw.collect_schema().names()
    # A header cell of the name of one it adds would be read in its place,
    # and lost
    clashing = [mark.column for mark in marks if mark.column in present]
    if clashing:
        msg = (
            f"the table's header has {clashing[0]}, the name of the column"
            f" params.{QUARTER_CELLS} adds beside {quarters.column}"
        )
        raise CleanError(msg)
    # By whichever of the column's names the header has; one it has none of is
    # missing, which clean_table refuses, as it does any declared column
    # missing. Each cell in the sheet's order, so the first cell refused is
    # the first on the sheet, and each is judged against the one above it
    read = raw
    for header in headers_of(table=table, names=[quarters.column], present=present):
        texts = raw.select(pl.col(header).drop_nulls()).collect().to_series()
        read_quarters = _quarters(
            cells=[_cell(text=text, header=header) for text in texts],
            first_year=quarters.first_year,
            header=header,
        )
        # Each text once, as a text given twice within a century is a quarter
        # repeated, which fails above; a century on, as JOBS01 would write
        # Jun 59 again in 2059, both are read as the later, which the table's
        # primary key then refuses as repeated
        read = read.with_columns(
            pl.col(header).replace_strict(
                {each.cell.written: each.period() for each in read_quarters}
            ),
            *(
                pl.col(header)
                .replace_strict(
                    {
                        each.cell.written: WRITTEN[each.cell.mark == mark]
                        for each in read_quarters
                    },
                    return_dtype=pl.String,
                )
                .alias(mark.column)
                for mark in marks
            ),
        )
    return read


def _cell(*, text: str, header: str) -> QuarterCell:
    month, space, rest = text.partition(SPACE)
    year_noted, spaced, marked = rest.partition(SPACE)
    year, note = year_noted[:YEAR_DIGITS], year_noted[YEAR_DIGITS:]
    mark, after, mark_note = marked.partition(SPACE)
    if not (
        space
        and month in MONTHS
        and (MONTHS.index(month) + 1) % QUARTER_MONTHS == 0
        and len(year) == YEAR_DIGITS
        and ascii_digits(text=year)
        and (not note or ascii_digits(text=note))
        and (not spaced or mark in ROUND_MARKS)
        and (not after or ascii_digits(text=mark_note))
    ):
        msg = (
            f"params.{QUARTER_CELLS} reads column {header} as quarters, as"
            f" {EXAMPLE}, and {text} is none: the last month of its quarter as %b"
            " writes it, Mar, Jun, Sep or Dec, then a space and its year's last"
            " two digits, then the number of a note run on after them, or a"
            " space and (r) or (p), then a space and a note's number, if any"
        )
        raise CleanError(msg)
    return QuarterCell(
        written=text,
        month=month,
        digits=int(year),
        mark=ROUND_MARKS[mark] if spaced else None,
    )


def _quarters(
    *, cells: list[QuarterCell], first_year: int, header: str
) -> list[Quarter]:
    # The first in the year the source gives, each after it a quarter on from
    # the one above it, its two digits its year's
    if not cells:
        return []
    first, *_ = cells
    if first_year % CENTURY != first.digits:
        msg = (
            f"params.{QUARTERS_FROM} says the first quarter of column {header} is"
            f" of {first_year}, and its first cell, {first.written}, gives another"
            " year: a release that starts its column in another year"
        )
        raise CleanError(msg)
    quarters = [
        Quarter(cell=first, ends=first_year * len(MONTHS) + MONTHS.index(first.month))
    ]
    for above, cell in pairwise(cells):
        year, month = divmod(quarters[-1].ends + QUARTER_MONTHS, len(MONTHS))
        if MONTHS[month] != cell.month or year % CENTURY != cell.digits:
            msg = (
                f"params.{QUARTER_CELLS} reads column {header} as quarters a"
                f" quarter apart, oldest first, and {cell.written} follows"
                f" {above.written}: a quarter dropped or repeated, or out of order"
            )
            raise CleanError(msg)
        quarters.append(Quarter(cell=cell, ends=quarters[-1].ends + QUARTER_MONTHS))
    return quarters
