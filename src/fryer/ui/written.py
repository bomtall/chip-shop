from typing import TYPE_CHECKING

from fryer.ui.charts import MONTH_FORMAT

if TYPE_CHECKING:
    from datetime import date

# Numbers as a dashboard's text writes them, each worked out from the data

# A fraction is written to four significant digits, which would write one of
# tens of thousands in powers of ten, so one of thousands is written whole
WRITTEN_WHOLE = 1_000
VOWELS = frozenset("aeiou")


def pounds(*, value: float) -> str:
    # A sum below nothing, as a sector's net worth may be, has its sign before
    # the pound, as -£5
    sign = "-" if value < 0 else ""
    return f"{sign}£{abs(value):,.0f}"


def whole(*, value: int) -> str:
    return f"{value:,}"


def count_of(*, value: int, noun: str) -> str:
    # A count and what it counts, the noun as it is of one: 1 month, 2 months
    return f"{whole(value=value)} {noun if value == 1 else plural(noun=noun)}"


def plural(*, noun: str) -> str:
    # Of the nouns a dashboard counts: a y after a consonant becomes ies, as
    # a country does, and every other takes an s
    if noun.endswith("y") and noun[-2:-1] not in VOWELS:
        return f"{noun[:-1]}ies"
    return f"{noun}s"


def percent(*, value: float) -> str:
    return f"{value:.1%}"


def fine_percent(*, value: float) -> str:
    # To hundredths of a point, as a share is written beside the range it must
    # be in, so one just outside it does not read as inside
    return f"{value:.2%}"


def tenths(*, value: float) -> str:
    return f"{value:,.1f}"


def hundredths(*, value: float) -> str:
    return f"{value:,.2f}"


def figure_text(*, value: float) -> str:
    # As a declaration writes it: a whole number with its thousands marked,
    # and a fraction to four significant digits
    if value.is_integer() or abs(value) >= WRITTEN_WHOLE:
        return f"{value:,.0f}"
    return f"{value:.4g}"


def times(*, value: float) -> str:
    # A ratio, as one figure is so many times another
    return f"{value:.1f} times"


def month_text(*, month: date) -> str:
    # A month as people write it, as the charts' tooltips write it
    return f"{month:{MONTH_FORMAT}}"
