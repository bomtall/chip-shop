from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.ids import ContentHash
from fryer.derive.collisions import FATAL, UNKNOWN
from fryer.ui import collisions as roads
from fryer.ui.collisions import (
    AREA,
    COMPARISONS,
    DAY,
    FEWEST,
    HOURS,
    LIGHT,
    LIMITS,
    NIGHT,
    NIGHT_AGAINST_DAY,
    ROAD_COLLISIONS,
    Alike,
    Hours,
    Ratios,
    YearInNumbers,
    alike,
    by_speed_limit,
    clock_text,
    hourly,
    in_numbers,
    monthly,
    ratios,
    regional_shares,
    unplaced,
    yearly_shares,
    years_of,
)
from fryer.ui.regions import GREAT_BRITAIN
from fryer.ui.snapshot import Published
from tests.derive.regions import LONDON, WALES
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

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
NIGHT_HOUR, DAY_HOUR, EVENING = 2, 10, 20


@dataclass(frozen=True, kw_only=True)
class Road:
    speed_limit: str
    area: str


FAST, SLOW = Road(speed_limit="60", area="rural"), Road(speed_limit="30", area="urban")


@dataclass(frozen=True, kw_only=True)
class Counted:
    # A row of the circumstances aggregate, every one of 2024 by daylight
    severity: str
    hour: int
    day: str
    road: Road
    collisions: int
    adjusted: float


def _counted(
    *, hour: int, road: Road, fatal: int, collisions: int, day: str
) -> list[Counted]:
    # A group's fatal collisions and its others
    return [
        Counted(
            severity=FATAL,
            hour=hour,
            day=day,
            road=road,
            collisions=fatal,
            adjusted=float(fatal),
        ),
        Counted(
            severity="slight",
            hour=hour,
            day=day,
            road=road,
            collisions=collisions - fatal,
            adjusted=0.0,
        ),
    ]


def _circumstances(*, rows: Sequence[Counted]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "year": [2024] * len(rows),
            "collision_severity": [each.severity for each in rows],
            "hour": [each.hour for each in rows],
            "day_of_week": [each.day for each in rows],
            "light_conditions": ["daylight"] * len(rows),
            "speed_limit": [each.road.speed_limit for each in rows],
            "urban_or_rural_area": [each.road.area for each in rows],
            "collisions": [each.collisions for each in rows],
            "fatal_or_serious_adjusted": [each.adjusted for each in rows],
        },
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
    )


# Night is deadlier on all roads, 6% of its collisions fatal against 1.4% by
# day, partly as more of it is on fast roads, and twice as deadly on like
# roads alone
BY_CIRCUMSTANCE = _circumstances(
    rows=[
        *_counted(hour=NIGHT_HOUR, road=FAST, fatal=10, collisions=100, day="tuesday"),
        *_counted(hour=DAY_HOUR, road=FAST, fatal=5, collisions=100, day="tuesday"),
        *_counted(hour=NIGHT_HOUR, road=SLOW, fatal=2, collisions=100, day="tuesday"),
        *_counted(hour=DAY_HOUR, road=SLOW, fatal=9, collisions=900, day="tuesday"),
        *_counted(hour=EVENING, road=SLOW, fatal=3, collisions=150, day="sunday"),
        # Too few to be drawn, and of a speed limit not recorded
        *_counted(
            hour=EVENING, road=SLOW, fatal=1, collisions=FEWEST - 1, day="tuesday"
        ),
        *_counted(
            hour=DAY_HOUR,
            road=Road(speed_limit=UNKNOWN, area="urban"),
            fatal=50,
            collisions=200,
            day="tuesday",
        ),
    ]
)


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


def test_each_hour_and_speed_limit_is_labelled_as_its_chart_orders_them() -> None:
    # Each label is made once, so the data and the chart's order agree
    hours = hourly(by_circumstance=BY_CIRCUMSTANCE)
    limits = by_speed_limit(by_circumstance=BY_CIRCUMSTANCE, grouping=AREA)

    assert list(HOURS) == list(range(24))
    assert list(HOURS.values())[:3] == ["00", "01", "02"]
    assert list(LIMITS.values()) == [
        "20 mph",
        "30 mph",
        "40 mph",
        "50 mph",
        "60 mph",
        "70 mph",
    ]
    assert set(hours["category"]) <= set(HOURS.values())
    assert set(limits["category"]) <= set(LIMITS.values())


def test_each_speed_limit_s_fatal_share_is_apart_for_each_grouping() -> None:
    shares = by_speed_limit(by_circumstance=BY_CIRCUMSTANCE, grouping=AREA)

    # A limit not recorded is left out
    assert shares.rows() == [
        ("30 mph", "Urban", 1_249, 15, 15 / 1_249),
        ("60 mph", "Rural", 200, 15, 0.075),
    ]
    assert by_speed_limit(by_circumstance=BY_CIRCUMSTANCE, grouping=LIGHT)[
        "series"
    ].unique().to_list() == ["Daylight"]


def test_a_comparison_is_made_on_all_roads_and_on_like_roads() -> None:
    found = ratios(by_circumstance=BY_CIRCUMSTANCE, comparison=NIGHT_AGAINST_DAY)

    # The day's collisions of a limit not recorded are left out, as they are
    # of no road like another
    assert (found.exposed_share, found.unexposed_share) == pytest.approx(
        (12 / 200, 14 / 1_000)
    )
    # Mantel and Haenszel's, of 5 and 1.8 over 2.5 and 0.9, the two kinds of
    # road's terms
    assert (found.all_roads, found.like_for_like) == pytest.approx((0.06 / 0.014, 2.0))


def test_a_comparison_with_no_collisions_on_one_side_has_no_ratio() -> None:
    dark = next(each for each in COMPARISONS if each.name == "Dark against daylight")

    found = ratios(by_circumstance=BY_CIRCUMSTANCE, comparison=dark)

    assert found == Ratios(
        comparison=dark,
        exposed_share=None,
        unexposed_share=found.unexposed_share,
        all_roads=None,
        like_for_like=None,
    )
    assert found.unexposed_share is not None


def test_the_years_counted_are_given_oldest_first() -> None:
    frame = pl.LazyFrame({"year": [2025, 2023, 2025]})

    assert years_of(by_circumstance=frame) == (2023, 2025)


@pytest.mark.parametrize(
    ("hour", "said"),
    [(0, "midnight"), (5, "5am"), (12, "noon"), (19, "7pm"), (24, "midnight")],
)
def test_an_hour_is_said_as_the_clock_says_it(hour: int, said: str) -> None:
    assert clock_text(hour=hour) == said


def test_night_and_day_are_the_hours_the_comparison_is_made_of() -> None:
    begun = pl.DataFrame({"hour": list(HOURS)})

    def held(*, hours: Hours) -> list[int]:
        return begun.filter(hours.held)["hour"].to_list()

    assert held(hours=NIGHT) == [0, 1, 2, 3, 4]
    assert held(hours=DAY) == list(range(7, 19))
    assert (NIGHT.starts, NIGHT.ends, DAY.starts, DAY.ends) == (
        "midnight",
        "5am",
        "7am",
        "7pm",
    )
    assert NIGHT_AGAINST_DAY.name == ("Night, midnight to 5am, against day, 7am to 7pm")


# Two versions of a year's collisions, as DfT's revision of it gives
FIRST_READ, REVISED = (
    ContentHash(synthetic_hash(label=label)) for label in ("collisions", "revised")
)


def aggregate_of(
    *, asset: str, frame: pl.LazyFrame, read: Mapping[str, ContentHash]
) -> Published:
    # An aggregate whose key of each year given was built from that version
    # of the year's collisions
    return Published(
        asset=asset,
        keys={key: ContentHash(synthetic_hash(label=f"{asset} {key}")) for key in read},
        frame=frame,
        built_from={key: {ROAD_COLLISIONS: (key,)} for key in read},
        built_with={
            key: {ROAD_COLLISIONS: frozenset({each})} for key, each in read.items()
        },
    )


@pytest.mark.parametrize(
    ("circumstances", "regions", "said"),
    [
        ({"2024": FIRST_READ}, {"2024": FIRST_READ}, Alike.ALIKE),
        ({}, {"2024": FIRST_READ}, Alike.UNPUBLISHED),
        ({"2024": FIRST_READ}, {}, Alike.UNPUBLISHED),
        ({"2024": FIRST_READ}, {"2024": REVISED}, Alike.APART),
    ],
)
def test_two_keys_of_a_year_are_alike_if_both_are_built_from_one_version(
    circumstances: Mapping[str, ContentHash],
    regions: Mapping[str, ContentHash],
    said: Alike,
) -> None:
    found = alike(
        by_circumstance=aggregate_of(
            asset=roads.BY_CIRCUMSTANCE, frame=pl.LazyFrame(), read=circumstances
        ),
        by_region=aggregate_of(asset=roads.BY_REGION, frame=BY_REGION, read=regions),
        year=2024,
    )

    assert found is said
