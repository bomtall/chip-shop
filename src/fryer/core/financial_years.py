from typing import TYPE_CHECKING

from fryer.core.period import MONTHS, QUARTERS

if TYPE_CHECKING:
    from datetime import date

# Codes of fryer's own beside strftime's, for a name that gives a period of a
# financial year, April to March, which no strftime code reads: the year, as
# its first year and the last two digits of the next joined by a hyphen, as
# 2025-26, and a quarter of it, its one digit, 1 for April to June. Braced, as
# fryer's own codes in a url are, so no strftime code can clash. Read in a
# release's name by fryer.fetch.released, and checked there by
# fryer.core.release_names as a declaration loads; and written, in the name
# of the sheet a file in sections is on, for its key's quarter, by
# fryer.core.sections. Here, apart from both, so the build that writes them
# does not reach how a listing reads a release's name
FINANCIAL_YEAR = "{financial_year}"
FINANCIAL_QUARTER = "{financial_quarter}"
# The month a financial year starts in, so January to March are in the second
# of the two years it names
FIRST_MONTH = 4


def last_two(*, year: int) -> str:
    # A year's last two digits, as a financial year writes its second
    return f"{year % 100:02d}"


def financial_written(*, text: str, day: date) -> str:
    # The text with each code written for the quarter of the financial year
    # the day is in, as Q{financial_quarter} {financial_year} is Q2 2010-11
    # for July 2010; text without them is as it was
    first = day.year if day.month >= FIRST_MONTH else day.year - 1
    quarter = (day.month - FIRST_MONTH) % MONTHS // (MONTHS // QUARTERS) + 1
    year = f"{first}-{last_two(year=first + 1)}"
    return text.replace(FINANCIAL_YEAR, year).replace(FINANCIAL_QUARTER, str(quarter))
