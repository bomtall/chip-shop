from datetime import date

import polars as pl
import pytest

from fryer.derive.collisions import UNKNOWN
from fryer.ui import collisions as roads
from fryer.ui.collisions import (
    AREA,
    COMPARISONS,
    FEWEST,
    GREAT_BRITAIN,
    LIGHT,
    NIGHT_AGAINST_DAY,
    Ratios,
    YearInNumbers,
    by_speed_limit,
    hourly,
    hours,
    in_numbers,
    limits,
    monthly,
    name_of,
    ratios,
    region_choices,
    regional_shares,
    unplaced,
    yearly_shares,
    years_of,
)

LONDON, WALES = "E12000007", "W92000004"
# Synthetic collisions as the regions aggregate counts them
BY_REGION = pl.LazyFrame(
    {
        "region_code": [LONDON, LONDON, LONDON, WALES, LONDON, LONDON],
        "month": [
            date(2023, 6, 1),
            date(2023, 6, 1),
            date(2024, 1, 1),
            date(2024, 1, 1),
            date(2024, 2, 1),
            date(2024, 2, 1),
        ],
        "collision_severity": [
            "slight",
            "serious",
            "fatal",
            "serious",
            "serious",
            "slight",
        ],
        "collisions": [8, 2, 1, 4, 3, 6],
        "fatal_or_serious_adjusted": [0.5, 1.5, 1.0, 4.0, 3.0, 1.0],
        "casualties": [9, 3, 2, 5, 4, 7],
    }
)
NIGHT, DAY, EVENING = 2, 10, 20
FAST, SLOW = ("60", "rural"), ("30", "urban")


def _counted(
    *,
    hour: int,
    road: tuple[str, str],
    fatal: int,
    collisions: int,
    day: str = "tuesday",
) -> list[tuple[int, str, int, str, str, str, str, int, float]]:
    # A group's fatal collisions and its others, each a row of the aggregate,
    # every one by daylight
    speed, area, light = *road, "daylight"
    return [
        (2024, "fatal", hour, day, light, speed, area, fatal, float(fatal)),
        (2024, "slight", hour, day, light, speed, area, collisions - fatal, 0.0),
    ]


def _circumstances(
    rows: list[tuple[int, str, int, str, str, str, str, int, float]],
) -> pl.LazyFrame:
    return pl.LazyFrame(
        rows,
        schema={
            "year": pl.Int64,
            "collision_severity": pl.String,
            "hour": pl.Int64,
            "day_of_week": pl.String,
            "light_conditions": pl.String,
            "speed_limit": pl.String,
            "urban_or_rural_area": pl.String,
            "collisions": pl.Int64,
            "fatal_or_serious_adjusted": pl.Float64,
        },
        orient="row",
    )


# Night is deadlier as recorded, 6% of its collisions fatal against 1.4% by
# day, partly as more of it is on fast roads, and twice as deadly on like
# roads alone
BY_CIRCUMSTANCE = _circumstances(
    [
        *_counted(hour=NIGHT, road=FAST, fatal=10, collisions=100),
        *_counted(hour=DAY, road=FAST, fatal=5, collisions=100),
        *_counted(hour=NIGHT, road=SLOW, fatal=2, collisions=100),
        *_counted(hour=DAY, road=SLOW, fatal=9, collisions=900),
        *_counted(hour=EVENING, road=SLOW, fatal=3, collisions=150, day="sunday"),
        # Too few to be drawn, and of a speed limit not recorded
        *_counted(hour=EVENING, road=SLOW, fatal=1, collisions=FEWEST - 1),
        *_counted(hour=DAY, road=(UNKNOWN, "urban"), fatal=50, collisions=200),
    ]
)


def test_a_region_is_named_as_the_ons_names_it_or_else_by_its_code() -> None:
    assert name_of(region=GREAT_BRITAIN) == "Great Britain"
    assert name_of(region=LONDON) == "London"
    assert name_of(region="E12999001") == "E12999001"


def test_great_britain_is_chosen_first_and_the_rest_by_code() -> None:
    assert region_choices(regions=[WALES, LONDON, WALES]) == {
        "Great Britain": GREAT_BRITAIN,
        "London": LONDON,
        "Wales": WALES,
    }


def test_a_year_in_numbers_sets_its_adjusted_share_against_the_year_before() -> None:
    numbers = in_numbers(by_region=BY_REGION, region=LONDON, year=2024)

    assert numbers == YearInNumbers(
        year=2024,
        collisions=10,
        casualties=13,
        fatal=1,
        recorded=4,
        adjusted=5.0,
        share_before=0.2,
    )
    assert (numbers.share,) == (0.5,)


def test_great_britain_adds_up_every_region() -> None:
    numbers = in_numbers(by_region=BY_REGION, region=GREAT_BRITAIN, year=2024)

    assert numbers is not None
    assert (numbers.collisions, numbers.recorded) == (14, 8)


def test_the_first_year_has_no_share_before_it() -> None:
    numbers = in_numbers(by_region=BY_REGION, region=LONDON, year=2023)

    assert numbers is not None
    assert numbers.share_before is None


def test_a_year_without_collisions_in_the_region_has_no_numbers() -> None:
    assert in_numbers(by_region=BY_REGION, region=WALES, year=2023) is None


def test_the_collisions_placed_in_no_region_are_those_the_regions_lack() -> None:
    # 16 collisions of 2024 counted, and 14 placed
    circumstances = pl.LazyFrame({"year": [2024, 2024], "collisions": [9, 7]})

    left_out = unplaced(by_circumstance=circumstances, by_region=BY_REGION, year=2024)

    assert left_out == 16 - 14


def test_each_month_is_fatal_or_serious_and_slight_as_adjusted() -> None:
    counted = monthly(by_region=BY_REGION, region=LONDON)

    assert counted.rows() == [
        (date(2023, 6, 1), roads.FATAL_OR_SERIOUS, 2.0),
        (date(2023, 6, 1), roads.SLIGHT, 8.0),
        (date(2024, 1, 1), roads.FATAL_OR_SERIOUS, 1.0),
        (date(2024, 1, 1), roads.SLIGHT, 0.0),
        (date(2024, 2, 1), roads.FATAL_OR_SERIOUS, 4.0),
        (date(2024, 2, 1), roads.SLIGHT, 5.0),
    ]


def test_each_year_s_share_is_given_as_recorded_and_as_adjusted() -> None:
    shares = yearly_shares(by_region=BY_REGION, region=LONDON)

    assert shares.rows() == [
        (2023, roads.ADJUSTED, 0.2),
        (2023, roads.RECORDED, 0.2),
        (2024, roads.ADJUSTED, 0.5),
        (2024, roads.RECORDED, 0.4),
    ]


def test_every_region_s_share_of_the_year_is_given_by_code_and_name() -> None:
    shares = regional_shares(by_region=BY_REGION, year=2024)

    assert shares.rows() == [
        (LONDON, "London", 10, 0.5),
        (WALES, "Wales", 4, 1.0),
    ]


def test_each_hour_s_fatal_share_is_apart_for_weekdays_and_weekends() -> None:
    shares = hourly(by_circumstance=BY_CIRCUMSTANCE)

    assert shares.rows() == [
        ("02", roads.WEEKDAYS, 200, 12, 0.06),
        ("10", roads.WEEKDAYS, 1_200, 64, 64 / 1_200),
        ("20", roads.WEEKENDS, 150, 3, 0.02),
    ]
    assert set(shares["category"]) <= set(hours())
    assert hours()[0] == "00"


def test_each_speed_limit_s_fatal_share_is_apart_for_each_grouping() -> None:
    shares = by_speed_limit(by_circumstance=BY_CIRCUMSTANCE, grouping=AREA)

    # A limit not recorded is left out
    assert shares.rows() == [
        ("30 mph", "Urban", 1_249, 15, 15 / 1_249),
        ("60 mph", "Rural", 200, 15, 0.075),
    ]
    assert set(shares["category"]) <= set(limits())
    assert by_speed_limit(by_circumstance=BY_CIRCUMSTANCE, grouping=LIGHT)[
        "series"
    ].unique().to_list() == ["Daylight"]


def test_a_comparison_is_made_as_recorded_and_on_like_roads() -> None:
    found = ratios(by_circumstance=BY_CIRCUMSTANCE, comparison=NIGHT_AGAINST_DAY)

    # The day's collisions of a limit not recorded are left out, as they are
    # of no road like another
    assert (found.exposed_share, found.unexposed_share) == pytest.approx(
        (12 / 200, 14 / 1_000)
    )
    # Mantel and Haenszel's, of 5 and 1.8 over 2.5 and 0.9, the two kinds of
    # road's terms
    assert (found.recorded, found.like_for_like) == pytest.approx((0.06 / 0.014, 2.0))


def test_a_comparison_with_no_collisions_on_one_side_has_no_ratio() -> None:
    dark = next(each for each in COMPARISONS if each.name == "Dark against daylight")

    found = ratios(by_circumstance=BY_CIRCUMSTANCE, comparison=dark)

    assert found == Ratios(
        comparison=dark,
        exposed_share=None,
        unexposed_share=found.unexposed_share,
        recorded=None,
        like_for_like=None,
    )
    assert found.unexposed_share is not None


def test_the_years_counted_are_given_oldest_first() -> None:
    frame = pl.LazyFrame({"year": [2025, 2023, 2025]})

    assert years_of(by_circumstance=frame) == (2023, 2025)
