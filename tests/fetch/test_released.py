from datetime import date

import pytest

from fryer.fetch.released import released_on

MONTHLY = "Waiting lists-{financial_year}-%B"
QUARTERLY = "Assessments {financial_year}: Quarter {financial_quarter}"


def test_a_name_in_strftime_codes_is_read_as_strptime_reads_it() -> None:
    names = ("Monthly sales %B %Y", "Sales for %d %B %Y")

    assert released_on(name="Sales for 5 November 2025", names=names) == date(
        2025, 11, 5
    )
    assert released_on(name="Sales of November 2025", names=names) is None


@pytest.mark.parametrize(
    ("name", "day"),
    [
        ("Waiting lists-2025-26-April", date(2025, 4, 1)),
        ("Waiting lists-2025-26-December", date(2025, 12, 1)),
        ("Waiting lists-2025-26-January", date(2026, 1, 1)),
        ("Waiting lists-2025-26-March", date(2026, 3, 1)),
        ("Waiting lists-1999-00-February", date(2000, 2, 1)),
    ],
    ids=["its first month", "december", "january", "its last month", "a century"],
)
def test_a_month_from_january_is_in_the_second_year(name: str, day: date) -> None:
    assert released_on(name=name, names=(MONTHLY,)) == day


@pytest.mark.parametrize(
    ("quarter", "day"),
    [
        (1, date(2026, 4, 1)),
        (2, date(2026, 7, 1)),
        (3, date(2026, 10, 1)),
        (4, date(2027, 1, 1)),
    ],
)
def test_a_quarter_of_a_financial_year_counts_from_april(
    quarter: int, day: date
) -> None:
    name = f"Assessments 2026-27: Quarter {quarter}"

    assert released_on(name=name, names=(QUARTERLY,)) == day


def test_a_financial_year_alone_is_read_from_its_first_day() -> None:
    # As a key of a year is the year a financial year starts in
    found = released_on(name="Extract 2025-26", names=("Extract {financial_year}",))

    assert found == date(2025, 4, 1)


@pytest.mark.parametrize(
    "name",
    [
        "Waiting lists-2025-27-January",
        "Waiting lists-2025/26-January",
        "Waiting lists-2025-2026-January",
        "Waiting lists-25-26-January",
        "Waiting lists-2025-26-Janvier",
        "Assessments 2026-27: Quarter 5",
        "Assessments 2026-27: Quarter",
    ],
    ids=[
        "years that do not follow on",
        "a slash",
        "both years in full",
        "the first year short",
        "no month",
        "no fifth quarter",
        "no quarter",
    ],
)
def test_a_financial_year_written_otherwise_is_not_read(name: str) -> None:
    assert released_on(name=name, names=(MONTHLY, QUARTERLY)) is None


def test_the_year_the_name_holds_where_it_says_is_read() -> None:
    # Another financial year earlier in the text is passed over for the one
    # the name puts in its place
    name = "Revised 2024-25 figures, 2025-26-January"
    names = ("Revised 2024-25 figures, {financial_year}-%B",)

    assert released_on(name=name, names=names) == date(2026, 1, 1)


@pytest.mark.parametrize(
    ("name", "written"),
    [
        ("Old 2024-25, new 2030-25-January", "Old 2024-25, new {financial_year}-%B"),
        (
            "Old 2024-25, new 2030-25: Quarter 1",
            "Old 2024-25, new {financial_year}: Quarter {financial_quarter}",
        ),
    ],
    ids=["a month", "a quarter"],
)
def test_a_year_not_followed_by_its_next_is_not_read_by_another(
    name: str, written: str
) -> None:
    # 25 follows 2024 elsewhere in the text, not 2030 where the name has it
    assert released_on(name=name, names=(written,)) is None


def test_a_quarter_without_its_year_is_not_read() -> None:
    names = ("Assessments: Quarter {financial_quarter}",)

    assert released_on(name="Assessments: Quarter 2", names=names) is None


@pytest.mark.parametrize(
    ("name", "day"),
    [
        ("Assessments-Quarter-1-2015-1-", date(2015, 4, 1)),
        ("Assessments-Quarter-4-2015-1-", date(2016, 1, 1)),
        ("Assessments-Quarter-1-2017-18", None),
    ],
    ids=["its first quarter", "its last quarter", "a financial year in full"],
)
def test_a_quarter_beside_its_years_first_alone_is_of_the_year_it_starts(
    name: str, day: date | None
) -> None:
    # As NHS England links 2015-16's first quarter's revision as
    # Quarter-1-2015-1-Revised, and no other link so
    names = ("Assessments-Quarter-{financial_quarter}-%Y-1-",)

    assert released_on(name=name, names=names) == day
