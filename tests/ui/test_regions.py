import polars as pl

from fryer.ui.regions import (
    ENGLAND_AND_WALES,
    GREAT_BRITAIN,
    in_region,
    name_of,
    region_choices,
    year_options,
)
from tests.derive.regions import LONDON, SCOTLAND, WALES

ROWS = pl.LazyFrame({"region_code": [LONDON, WALES, LONDON], "crimes": [1, 2, 3]})


def test_a_region_is_named_as_the_ons_names_it_or_else_by_its_code() -> None:
    assert name_of(region=LONDON) == "London"
    assert name_of(region=ENGLAND_AND_WALES) == "England and Wales"
    assert name_of(region=GREAT_BRITAIN) == "Great Britain"
    assert name_of(region="E12999001") == "E12999001"


def test_the_whole_is_chosen_first_and_the_rest_by_code() -> None:
    assert region_choices(regions=[WALES, LONDON, WALES], whole=ENGLAND_AND_WALES) == {
        "England and Wales": ENGLAND_AND_WALES,
        "London": LONDON,
        "Wales": WALES,
    }
    assert list(
        region_choices(regions=[WALES, SCOTLAND, LONDON], whole=GREAT_BRITAIN)
    ) == ["Great Britain", "London", "Scotland", "Wales"]


def test_a_region_s_rows_are_its_own_and_the_whole_s_every_one() -> None:
    def crimes(*, region: str) -> list[int]:
        return (
            in_region(frame=ROWS, region=region, whole=ENGLAND_AND_WALES)
            .collect()["crimes"]
            .to_list()
        )

    assert crimes(region=LONDON) == [1, 3]
    assert crimes(region=ENGLAND_AND_WALES) == [1, 2, 3]
    assert in_region(frame=ROWS, region=GREAT_BRITAIN, whole=GREAT_BRITAIN) is ROWS


def test_the_newest_year_is_offered_first() -> None:
    assert year_options(years=[2024, 2026, 2025]) == ("2026", "2025", "2024")
