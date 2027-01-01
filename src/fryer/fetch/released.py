import time
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

from fryer.core.period import MONTHS, QUARTERS
from fryer.core.release_names import (
    FINANCIAL_QUARTER,
    FINANCIAL_YEAR,
    FIRST_YEAR,
    MONTH_CODES,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

# The month a financial year starts in, so January to March are in the second
# of the two years it names
FIRST_MONTH = 4
# A financial year as written: its first year's four digits, a hyphen and the
# next year's last two
WRITTEN = len("2025-26")


@dataclass(frozen=True, kw_only=True)
class _Quarter:
    # The quarter of a financial year a name reads, 0 for April to June, and
    # the year strptime read of the rest
    number: int
    year: int


def released_on(*, name: str, names: tuple[str, ...]) -> date | None:
    # The day a release's name says it is of, by the first format it fits
    for each in names:
        day = _read(name=name, written=each)
        if day is not None:
            return day
    return None


def _read(*, name: str, written: str) -> date | None:
    if FINANCIAL_YEAR in written:
        for first in _first_years(text=name):
            day = _in_financial_year(name=name, written=written, first=first)
            if day is not None:
                return day
        return None
    if FINANCIAL_QUARTER in written:
        # Beside its financial year's first year alone, which %Y reads, as
        # Quarter-1-2015 is April to June 2015; one without it is of no year
        read = _quarter(name=name, written=written) if FIRST_YEAR in written else None
        return None if read is None else _first_day(quarter=read)
    parsed = _parsed(name=name, written=written)
    if parsed is None:
        return None
    return date(parsed.tm_year, parsed.tm_mon, parsed.tm_mday)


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
        read = _quarter(name=name, written=as_first)
        if read is None or read.year != first:
            return None
        return _first_day(quarter=read)
    parsed = _parsed(name=name, written=as_first)
    if parsed is None or parsed.tm_year != first:
        return None
    # A name without a month's code is of the year as a whole, from its first
    # day; one holds no day's, as it loads
    if not any(code in written for code in MONTH_CODES):
        return _months_in(first=first, months=0)
    return _months_in(first=first, months=(parsed.tm_mon - FIRST_MONTH) % MONTHS)


def _quarter(*, name: str, written: str) -> _Quarter | None:
    # A name reads one quarter at most, as each is written by its own digit
    for number in range(QUARTERS):
        with_quarter = written.replace(FINANCIAL_QUARTER, str(number + 1))
        parsed = _parsed(name=name, written=with_quarter)
        if parsed is not None:
            return _Quarter(number=number, year=parsed.tm_year)
    return None


def _first_day(*, quarter: _Quarter) -> date:
    # Of a quarter of the financial year whose first year strptime read
    return _months_in(first=quarter.year, months=quarter.number * MONTHS // QUARTERS)


def _months_in(*, first: int, months: int) -> date:
    # The first day of the month so many months after the start of the
    # financial year whose first year is first
    years, month = divmod(FIRST_MONTH - 1 + months, MONTHS)
    return date(first + years, month + 1, 1)
