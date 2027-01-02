from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.clean.period_cells import ABBREVIATED
from fryer.core.months import MONTH_NAMES
from fryer.core.sheet_layout import ROLLING_PERIODS

if TYPE_CHECKING:
    from fryer.core.declaration import Table

# Each month as %b writes it, its name's first three letters, in the year's
# order, so the month after December is January
MONTHS = tuple(name[:ABBREVIATED] for name in MONTH_NAMES)
# How many months a period runs over, what parts its first month from its
# last and its months from its year, and how many digits the year has, so
# what follows them is the number of a note
RUNNING = 3
TO, SPACE = "-", " "
YEAR_DIGITS = 4
# A period as a refusal shows it
EXAMPLE = f"{MONTHS[0]}{TO}{MONTHS[RUNNING - 1]}{SPACE}1971"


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
    """
    read = raw
    # By whichever of the column's names the header has; one it has none of is
    # missing, which clean_table refuses, as it does any declared column
    # missing. Each text once, in the sheet's order, so the first cell refused
    # is the first on the sheet
    for header in headers_of(
        table=table, names=[column], present=raw.collect_schema().names()
    ):
        texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
        periods = {
            text: _period(text=text, header=header)
            for text in texts.collect().to_series()
        }
        read = read.with_columns(pl.col(header).replace_strict(periods))
    return read


def _period(*, text: str, header: str) -> str:
    months, space, rest = text.partition(SPACE)
    first, to, last = months.partition(TO)
    year, note = rest[:YEAR_DIGITS], rest[YEAR_DIGITS:]
    if not (
        to
        and space
        and _running(first=first, last=last)
        and _digits(text=year)
        and len(year) == YEAR_DIGITS
        and (not note or _digits(text=note))
    ):
        msg = (
            f"params.{ROLLING_PERIODS} reads column {header} as periods of three"
            f" months running, as {EXAMPLE}, and {text} is none: its first and"
            " last month as %b writes each, a dash between, then a space and the"
            " last month's year, and the number of a note after it, if any"
        )
        raise CleanError(msg)
    return f"{months}{SPACE}{year}"


def _running(*, first: str, last: str) -> bool:
    # The last month the third from the first, over a year's end too
    return (
        first in MONTHS
        and last in MONTHS
        and (MONTHS.index(first) + RUNNING - 1) % len(MONTHS) == MONTHS.index(last)
    )


def _digits(*, text: str) -> bool:
    # ASCII alone, as isdigit() takes digits of other scripts too
    return text.isascii() and text.isdigit()
