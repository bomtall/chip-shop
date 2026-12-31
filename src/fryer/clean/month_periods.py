from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figure_cells import WRITTEN
from fryer.clean.period_cells import ABBREVIATED, SPACE
from fryer.core.frozen import FrozenModel
from fryer.core.months import MONTH_NAMES
from fryer.core.sheet_layout import MONTH_NAMED, PERIOD, PERIOD_MONTH, MonthWritten

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.sheet_layout import MonthPeriods

# Each month's name, January first, as each way of writing it writes it
NAMES = {
    MonthWritten.IN_FULL: MONTH_NAMES,
    MonthWritten.SHORT: tuple(name[:ABBREVIATED] for name in MONTH_NAMES),
}
# The digits of a year as %Y writes it
YEAR_DIGITS = 4


class MonthPeriod(FrozenModel):
    # A period of the second kind, by its month as its header writes it, and
    # its year
    month: str
    year: str


def month_periods(*, raw: pl.LazyFrame, periods: MonthPeriods) -> pl.LazyFrame:
    """Read each period of a second kind as its year, with its month beside it.

    The rows are a table of period columns read as a row for each id and
    period, its period the text its header cell names, less its notes and
    unit. A period that reads as the source says one of the second kind is
    written, its words, its month as the source says, then a space and its
    year, as Year ending September 2026, is read as its year, 2026, for the
    period's cast to read as it reads one of the table's own; its month,
    September, as written, is kept in a column the reader adds, null for a
    period of the table's own kind, and a second column says true or false
    whether the period is of the second kind, which keys it apart from the
    table's own period of its year, as the calendar year 2026 and the year
    ending December 2026 are. Any other period is left as it is, for the cast
    to read or refuse, so one headed otherwise, as 12 months to September
    2026, fails as a period of the table's own kind would. Two periods of the
    second kind in one year, as Jun 2026 and Sep 2026, would share a key, so
    fail the build. Nothing is worked out from either kind: a derived table
    lines them up.
    """
    texts = raw.select(pl.col(PERIOD).unique(maintain_order=True)).collect()
    named = {
        text: found
        for text in texts.to_series()
        if (found := _month_period(text=text, periods=periods)) is not None
    }
    _refuse_shared_years(named=named)
    period = pl.col(PERIOD)
    return raw.with_columns(
        period.replace({text: each.year for text, each in named.items()}),
        period.replace_strict(
            {text: each.month for text, each in named.items()},
            default=None,
            return_dtype=pl.String,
        ).alias(PERIOD_MONTH),
        pl.when(period.is_in(list(named)))
        .then(pl.lit(WRITTEN[True]))
        .otherwise(pl.lit(WRITTEN[False]))
        .alias(MONTH_NAMED),
    )


def _month_period(*, text: str, periods: MonthPeriods) -> MonthPeriod | None:
    # By string methods: its words, a month's name written as the source says,
    # then a space and four digits, and nothing else
    if not text.startswith(periods.words):
        return None
    month, space, year = text.removeprefix(periods.words).partition(SPACE)
    named = month in NAMES[periods.month]
    dated = len(year) == YEAR_DIGITS and year.isascii() and year.isdigit()
    return MonthPeriod(month=month, year=year) if space and named and dated else None


def _refuse_shared_years(*, named: Mapping[str, MonthPeriod]) -> None:
    years: dict[str, list[str]] = {}
    for text, each in named.items():
        years.setdefault(each.year, []).append(text)
    shared = sorted(year for year, texts in years.items() if len(texts) > 1)
    if shared:
        each = "; ".join(f"{year} from {', '.join(years[year])}" for year in shared)
        msg = (
            "the table's header names more than one period of the second kind in"
            f" a year, which would share a key: {each}"
        )
        raise CleanError(msg)
