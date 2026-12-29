import time
from datetime import date
from typing import TYPE_CHECKING

from fryer.core.period import MONTHS, QUARTERS

if TYPE_CHECKING:
    from collections.abc import Iterator

# Codes of fryer's own beside strftime's, for a name that gives a period of a
# financial year, April to March, which no strftime code reads: the year, as
# its first year and the last two digits of the next joined by a hyphen, as
# 2025-26, and a quarter of it, its one digit, 1 for April to June. A quarter
# is read only beside the year it is of
FINANCIAL_YEAR = "{financial_year}"
FINANCIAL_QUARTER = "{financial_quarter}"
# The month a financial year starts in, so January to March are in the second
# of the two years it names
FIRST_MONTH = 4
# The codes by which strftime reads a month, so a name of a financial year
# without one is of the year as a whole, from its first day
MONTH_CODES = ("%b", "%B", "%m")
# A financial year as written: its first year's four digits, a hyphen and the
# next year's last two
WRITTEN = len("2025-26")


def released_on(*, name: str, names: tuple[str, ...]) -> date | None:
    # The day a release's name says it is of, by the first format it fits
    for each in names:
        day = _read(name=name, written=each)
        if day is not None:
            return day
    return None


def _read(*, name: str, written: str) -> date | None:
    if FINANCIAL_YEAR not in written:
        parsed = _parsed(name=name, written=written)
        if parsed is None:
            return None
        return date(parsed.tm_year, parsed.tm_mon, parsed.tm_mday)
    for first in _first_years(text=name):
        day = _in_financial_year(name=name, written=written, first=first)
        if day is not None:
            return day
    return None


def _parsed(*, name: str, written: str) -> time.struct_time | None:
    # Parsed as a struct, not a datetime, as it has no time of day, and month
    # names in English, as Python reads them unless a locale is set
    try:
        return time.strptime(name, written)
    except ValueError:
        return None


def _first_years(*, text: str) -> Iterator[int]:
    # Each year the text names as a financial year's first, as 2025 in 2025-26
    for at in range(len(text) - WRITTEN + 1):
        year, hyphen, next_year = text[at : at + 4], text[at + 4], text[at + 5 : at + 7]
        if (
            year.isascii()
            and year.isdigit()
            and hyphen == "-"
            and next_year == _last_two(year=int(year) + 1)
        ):
            yield int(year)


def _last_two(*, year: int) -> str:
    return f"{year % 100:02d}"


def _in_financial_year(*, name: str, written: str, first: int) -> date | None:
    # The financial year is read as its first year, by strptime, followed by
    # the next year's last two digits, so a name that writes another year
    # there is not read as this one
    as_first = written.replace(FINANCIAL_YEAR, f"%Y-{_last_two(year=first + 1)}")
    if FINANCIAL_QUARTER in written:
        return _quarter(name=name, written=as_first, first=first)
    parsed = _parsed(name=name, written=as_first)
    if parsed is None or parsed.tm_year != first:
        return None
    if not any(code in written for code in MONTH_CODES):
        return _months_in(first=first, months=0, day=1)
    months = (parsed.tm_mon - FIRST_MONTH) % MONTHS
    return _months_in(first=first, months=months, day=parsed.tm_mday)


def _quarter(*, name: str, written: str, first: int) -> date | None:
    for quarter in range(QUARTERS):
        with_quarter = written.replace(FINANCIAL_QUARTER, str(quarter + 1))
        parsed = _parsed(name=name, written=with_quarter)
        if parsed is not None and parsed.tm_year == first:
            return _months_in(first=first, months=quarter * MONTHS // QUARTERS, day=1)
    return None


def _months_in(*, first: int, months: int, day: int) -> date:
    # The day of the month so many months after the start of the financial
    # year whose first year is first
    years, month = divmod(FIRST_MONTH - 1 + months, MONTHS)
    return date(first + years, month + 1, day)
