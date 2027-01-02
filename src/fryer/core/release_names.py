from typing import TYPE_CHECKING

from fryer.core.declaration import ItemListing, ListedKeys, WordPressListing

if TYPE_CHECKING:
    from fryer.core.declaration import Keys, Source

# Codes of fryer's own beside strftime's, for a name of a release that gives a
# period of a financial year, April to March, which no strftime code reads:
# the year, as its first year and the last two digits of the next joined by a
# hyphen, as 2025-26, and a quarter of it, its one digit, 1 for April to June.
# Braced, as fryer's own codes in a url are, so no strftime code can clash.
# Read by fryer.fetch.released, and checked here as a declaration loads
FINANCIAL_YEAR = "{financial_year}"
FINANCIAL_QUARTER = "{financial_quarter}"
# The codes by which strftime reads a month, the only ones a name of a
# financial year may hold: strptime checks a day against the year it reads,
# the first, where January to March are of the second, and any other year's
# code would be a second year
MONTH_CODES = ("%b", "%B", "%m")
# The code by which a name gives a quarter's financial year by its first year
# alone, where it writes no other, as a link written Quarter-1-2015 for
# 2015-16's first quarter
FIRST_YEAR = "%Y"
WHERE = "keys.listing.names"
# How a file's name writes the day of its edition, in strftime codes, where a
# page offers each edition beside those before it, as %d%b%y for
# UKHHcons_17Sep26.ods: a source's params.filename_date, read by
# fryer.fetch.named_file, whose year is checked here as a declaration loads
FILENAME_DATE = "filename_date"
# The codes by which strftime reads a year, one of which, or a financial year,
# such a day holds, as strptime reads a day of no year as one of 1900
YEAR_CODES = ("%Y", "%y")


def name_problems(*, keys: Keys | None) -> list[str]:
    # A name a listing could not read as it says, refused as it loads rather
    # than offering no key, or no newest file, when the listing runs; a
    # derived asset has no keys
    if not isinstance(keys, ListedKeys):
        return []
    listing = keys.listing
    if not isinstance(listing, ItemListing | WordPressListing):
        return []
    return [
        problem
        for name in listing.names
        if (problem := _problem(name=name)) is not None
    ]


def filename_date_problems(*, source: Source | None) -> list[str]:
    # A day of an edition that writes no year, refused as it loads rather than
    # choosing the newest of a page's editions by its day of the year alone;
    # what is no text, the fetch's model refuses
    written = None if source is None else source.params.get(FILENAME_DATE)
    if not isinstance(written, str) or FINANCIAL_YEAR in written:
        return []
    if any(code in YEAR_CODES for code in _codes(name=written)):
        return []
    msg = (
        f"source.params.{FILENAME_DATE}: {written} writes no year, by"
        f" {' or '.join(YEAR_CODES)} or {FINANCIAL_YEAR}, so each edition's day"
        " would be read as one of 1900, and the newest chosen by its day of the"
        " year alone"
    )
    return [msg]


def _problem(*, name: str) -> str | None:
    quarter = FINANCIAL_QUARTER in name
    codes = _codes(name=name)
    if FINANCIAL_YEAR not in name:
        if quarter and codes != [FIRST_YEAR]:
            return (
                f"{WHERE}: {name} has {FINANCIAL_QUARTER} without {FINANCIAL_YEAR},"
                f" the year it is a quarter of, or {FIRST_YEAR} and no other"
                " code, the first of its two"
            )
        return None
    other = [code for code in codes if code not in MONTH_CODES]
    if other:
        return (
            f"{WHERE}: {name} has {other[0]} beside {FINANCIAL_YEAR}, which is read"
            f" with no strftime code but a month's, {', '.join(MONTH_CODES)}"
        )
    if quarter and codes:
        return (
            f"{WHERE}: {name} has {codes[0]} beside {FINANCIAL_QUARTER}, as a name"
            " gives its quarter or its month, not both"
        )
    return None


def _codes(*, name: str) -> list[str]:
    # Each strftime code a name holds, a % and the character after it, as
    # strftime writes one; %% is a % written as text, so not a code
    codes: list[str] = []
    rest = name
    while "%" in rest:
        rest = rest.partition("%")[2]
        if rest[:1] != "%":
            codes.append(f"%{rest[:1]}")
        rest = rest[1:]
    return codes
