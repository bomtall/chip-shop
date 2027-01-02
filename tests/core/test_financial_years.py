from datetime import date

import pytest

from fryer.core.financial_years import financial_written

NAMED = "Q{financial_quarter} {financial_year} VTE risk assessments"


@pytest.mark.parametrize(
    ("day", "written"),
    [
        (date(2010, 7, 1), "Q2 2010-11 VTE risk assessments"),
        (date(2010, 4, 1), "Q1 2010-11 VTE risk assessments"),
        (date(2011, 3, 31), "Q4 2010-11 VTE risk assessments"),
        (date(1999, 12, 1), "Q3 1999-00 VTE risk assessments"),
    ],
    ids=[
        "a quarter's first day",
        "the year's first day",
        "the year's last day, in the next calendar year",
        "a year ending in the next century",
    ],
)
def test_a_name_is_written_for_the_quarter_of_the_financial_year_a_day_is_in(
    day: date, written: str
) -> None:
    assert financial_written(text=NAMED, day=day) == written


def test_a_name_without_the_codes_is_written_as_it_is() -> None:
    named = "Q2 2011-12 VTE Risk Assessments"

    assert financial_written(text=named, day=date(2010, 7, 1)) == named
