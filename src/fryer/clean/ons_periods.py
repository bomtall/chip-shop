from datetime import MINYEAR, date

from fryer.core.period import Step, key_of, period_on

# How an ONS time series writes its months, as 1988 JAN
MONTHS = (
    "JAN",
    "FEB",
    "MAR",
    "APR",
    "MAY",
    "JUN",
    "JUL",
    "AUG",
    "SEP",
    "OCT",
    "NOV",
    "DEC",
)
# And its quarters, as 1988 Q1, each by the month it starts in
QUARTERS = {"Q1": 1, "Q2": 4, "Q3": 7, "Q4": 10}
YEAR_DIGITS = 4


def period_key(*, label: str) -> str | None:
    """Give the key of a period of an ONS time series, or None for other labels.

    A year is written as 1988, a quarter as 1988 Q1 and a month as 1988 JAN,
    and each is given in the formats of the plan's keys, 1988, 1988-Q1 and
    1988-01, so a series' periods sort in time order within each step.
    """
    year, space, part = label.partition(" ")
    if not (len(year) == YEAR_DIGITS and year.isascii() and year.isdigit()):
        return None
    if int(year) < MINYEAR:
        return None
    if not space:
        return _key(step=Step.YEAR, year=int(year), month=1)
    if part in QUARTERS:
        return _key(step=Step.QUARTER, year=int(year), month=QUARTERS[part])
    if part in MONTHS:
        return _key(step=Step.MONTH, year=int(year), month=MONTHS.index(part) + 1)
    return None


def _key(*, step: Step, year: int, month: int) -> str:
    # Written by the one function that writes each format
    return key_of(step=step, period=period_on(step=step, day=date(year, month, 1)))
