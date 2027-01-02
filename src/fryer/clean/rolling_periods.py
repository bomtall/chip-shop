from itertools import pairwise
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.clean.month_periods import NAMES, YEAR_DIGITS
from fryer.clean.period_cells import SPACE
from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import ROLLING_PERIODS, MonthWritten

if TYPE_CHECKING:
    from fryer.core.declaration import Table

# Each month as %b writes it, in the year's order, so the month after
# December is January
MONTHS = NAMES[MonthWritten.SHORT]
# How many months a period runs over, and what parts its first month from its
# last
RUNNING = 3
TO = "-"
# A period as a refusal shows it
EXAMPLE = f"{MONTHS[0]}{TO}{MONTHS[RUNNING - 1]}{SPACE}1971"


class RollingPeriod(FrozenModel):
    # A cell of a column of periods of three months running: its text, notes
    # and all, the period as the sheet writes it, less a note's number, and
    # the month it ends in, counted from January of year 0, so the period a
    # month after it ends in the month after, one more, over a year's end too.
    # What it ends in is for the check of the periods' order alone, and is not
    # kept
    written: str
    period: str
    ends: int


def rolling_periods(*, table: Table, raw: pl.LazyFrame, column: str) -> pl.LazyFrame:
    """Read each cell of a declared column of periods of three months running.

    As the ONS's Labour Force Survey gives a period each month, each running
    over the month and the two before it, so overlapping the last: its first
    and last month as %b writes each, a dash between, then a space and the
    last month's year, as Jan-Mar 1971, or Nov-Jan 2026 for November 2025 to
    January 2026. Each is its own period, read as the sheet writes it, with
    nothing worked out of it, as a derived table may; less the number of a
    note run on after its year, as Jun-Aug 20111 writes note 1 after Jun-Aug
    2011, as the notes after a period in a header cell are left out, so a
    period a release gives another note, or none, is the period the release
    before gave. A cell of any other form, as months that do not run three
    in order, a month written otherwise, or a year of other than four digits,
    fails the build rather than being kept as a period it is not; an empty
    cell stays empty, for the validators to hold back its key.

    The periods run a month apart, oldest first, as the sheets give them, so
    each ends in the month after the one above it, the year turning where a
    period ends in January: one that does not fails the build, as a period
    dropped or repeated, or one whose year is not its last month's, as
    Nov-Jan 2025 for November 2025 to January 2026, which would put each
    period over a year's end under the key of the one a year before, or a
    short year run on to a note's number, as Jun-Aug 1112.
    """
    read = raw
    # By whichever of the column's names the header has; one it has none of is
    # missing, which clean_table refuses, as it does any declared column
    # missing. Each cell in the sheet's order, so the first cell refused is
    # the first on the sheet, and each is judged against the one above it
    for header in headers_of(
        table=table, names=[column], present=raw.collect_schema().names()
    ):
        cells = raw.select(pl.col(header).drop_nulls()).collect().to_series()
        periods = {text: _period(text=text, header=header) for text in cells}
        _refuse_out_of_order(periods=[periods[text] for text in cells], header=header)
        read = read.with_columns(
            pl.col(header).replace_strict(
                {text: each.period for text, each in periods.items()}
            )
        )
    return read


def _period(*, text: str, header: str) -> RollingPeriod:
    months, space, rest = text.partition(SPACE)
    first, to, last = months.partition(TO)
    year, note = rest[:YEAR_DIGITS], rest[YEAR_DIGITS:]
    if not (
        to
        and space
        and _running(first=first, last=last)
        and ascii_digits(text=year)
        and len(year) == YEAR_DIGITS
        and (not note or ascii_digits(text=note))
    ):
        msg = (
            f"params.{ROLLING_PERIODS} reads column {header} as periods of three"
            f" months running, as {EXAMPLE}, and {text} is none: its first and"
            " last month as %b writes each, a dash between, then a space and the"
            " last month's year, and the number of a note after it, if any"
        )
        raise CleanError(msg)
    return RollingPeriod(
        written=text,
        period=f"{months}{SPACE}{year}",
        ends=int(year) * len(MONTHS) + MONTHS.index(last),
    )


def _refuse_out_of_order(*, periods: list[RollingPeriod], header: str) -> None:
    # Each a month after the one above it, named as the sheet writes each
    for above, period in pairwise(periods):
        if period.ends != above.ends + 1:
            msg = (
                f"params.{ROLLING_PERIODS} reads column {header} as periods of"
                f" three months running a month apart, oldest first, and"
                f" {period.written} follows {above.written}: a period dropped or"
                " repeated, or one whose year is not its last month's"
            )
            raise CleanError(msg)


def _running(*, first: str, last: str) -> bool:
    # The last month the third from the first, over a year's end too
    return (
        first in MONTHS
        and last in MONTHS
        and (MONTHS.index(first) + RUNNING - 1) % len(MONTHS) == MONTHS.index(last)
    )


def ascii_digits(*, text: str) -> bool:
    # ASCII alone, as isdigit() takes digits of other scripts too
    return text.isascii() and text.isdigit()
