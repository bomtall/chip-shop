from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.collisions import UNKNOWN, by_circumstance, by_region
from fryer.ui.collisions import BY_CIRCUMSTANCE, BY_REGION
from tests.derive.regions import (
    LONDON,
    NORTH_EAST,
    SCOTLAND,
    SCOTLAND_PSEUDO,
    WALES,
    WALES_PSEUDO,
    Postcode,
    directory_of,
)
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Sequence

# The directory's postcodes: a district of England, one of Wales and one of
# Scotland, which the directory gives pseudo regions; two LSOAs a later
# census renumbered; an LSOA whose postcodes it places in two regions, most
# of them in London; a district it places in two regions, most of its
# postcodes in the North East; and a postcode with no grid reference, so in
# no region
DIRECTORY = (
    Postcode(
        district="E09000001",
        lsoa_2011="E01000001",
        lsoa_2021="E01000001",
        region=LONDON,
    ),
    Postcode(
        district="W06000001",
        lsoa_2011="W01000001",
        lsoa_2021="W01000001",
        region=WALES_PSEUDO,
        country=WALES,
    ),
    Postcode(
        district="S12000001",
        lsoa_2011=None,
        lsoa_2021=None,
        region=SCOTLAND_PSEUDO,
        country=SCOTLAND,
    ),
    Postcode(
        district="E06000001",
        lsoa_2011="E01011111",
        lsoa_2021="E01033333",
        region=NORTH_EAST,
    ),
    *[
        Postcode(
            district="E09000002",
            lsoa_2011="E01022222",
            lsoa_2021="E01022222",
            region=LONDON,
        )
    ]
    * 2,
    Postcode(
        district="E06000002",
        lsoa_2011="E01022222",
        lsoa_2021="E01022222",
        region=NORTH_EAST,
    ),
    *[
        Postcode(
            district="E06000004",
            lsoa_2011="E01055555",
            lsoa_2021="E01055555",
            region=NORTH_EAST,
        )
    ]
    * 2,
    Postcode(
        district="E06000004",
        lsoa_2011="E01066666",
        lsoa_2021="E01066666",
        region=LONDON,
    ),
    Postcode(
        district="E09000003", lsoa_2011="E01044444", lsoa_2021="E01044444", region=None
    ),
)


@dataclass(frozen=True, kw_only=True)
class Collision:
    district: str = "E09000001"
    lsoa: str | None = "E01000001"
    severity: str = "slight"
    on: date = date(2024, 3, 5)
    day: str = "tuesday"
    time: str = "08:30"
    light: str | None = "daylight"
    speed_limit: int | None = 30
    area: str | None = "urban"
    serious_chance: float = 0.0
    casualties: int = 1


def _collisions(*, happened: Sequence[Collision]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "local_authority_ons_district": [each.district for each in happened],
            "lsoa_of_accident_location": [each.lsoa for each in happened],
            "collision_severity": [each.severity for each in happened],
            "date": [each.on for each in happened],
            "day_of_week": [each.day for each in happened],
            "time": [each.time for each in happened],
            "light_conditions": [each.light for each in happened],
            "speed_limit": [each.speed_limit for each in happened],
            "urban_or_rural_area": [each.area for each in happened],
            "collision_adjusted_severity_serious": [
                each.serious_chance for each in happened
            ],
            "number_of_casualties": [each.casualties for each in happened],
        },
        schema={
            "local_authority_ons_district": pl.String,
            "lsoa_of_accident_location": pl.String,
            "collision_severity": pl.String,
            "date": pl.Date,
            "day_of_week": pl.String,
            "time": pl.String,
            "light_conditions": pl.String,
            "speed_limit": pl.Int64,
            "urban_or_rural_area": pl.String,
            "collision_adjusted_severity_serious": pl.Float64,
            "number_of_casualties": pl.Int64,
        },
    )


def _circumstances(*, happened: Sequence[Collision]) -> list[dict[str, object]]:
    built = by_circumstance(road_collisions=_collisions(happened=happened))
    return built.collect().sort(pl.all()).to_dicts()


def _regions(*, happened: Sequence[Collision]) -> list[dict[str, object]]:
    built = by_region(
        road_collisions=_collisions(happened=happened),
        postcode_directory=directory_of(postcodes=DIRECTORY),
    )
    return built.collect().sort(pl.all()).to_dicts()


def _placed(*, happened: Sequence[Collision]) -> dict[str, int]:
    return _placed_by(happened=happened, postcodes=DIRECTORY)


def _placed_by(
    *, happened: Sequence[Collision], postcodes: Sequence[Postcode]
) -> dict[str, int]:
    built = by_region(
        road_collisions=_collisions(happened=happened),
        postcode_directory=directory_of(postcodes=postcodes),
    ).collect()
    return dict(zip(built["region_code"], built["collisions"], strict=True))


def test_collisions_are_counted_per_year_severity_hour_day_and_road() -> None:
    happened = [
        Collision(time="08:05", serious_chance=0.25),
        Collision(time="08:55", serious_chance=0.5),
        Collision(time="09:00", severity="serious", serious_chance=1.0),
    ]

    built = _circumstances(happened=happened)

    assert built == [
        {
            "year": 2024,
            "collision_severity": "serious",
            "hour": 9,
            "day_of_week": "tuesday",
            "light_conditions": "daylight",
            "speed_limit": "30",
            "urban_or_rural_area": "urban",
            "collisions": 1,
            "fatal_or_serious_adjusted": 1.0,
        },
        {
            "year": 2024,
            "collision_severity": "slight",
            "hour": 8,
            "day_of_week": "tuesday",
            "light_conditions": "daylight",
            "speed_limit": "30",
            "urban_or_rural_area": "urban",
            "collisions": 2,
            "fatal_or_serious_adjusted": 0.75,
        },
    ]


def test_a_fatal_collision_is_fatal_or_serious_whatever_its_chance() -> None:
    # DfT gives a fatal collision no chance of being serious, as it is fatal
    [built] = _circumstances(happened=[Collision(severity="fatal")])

    assert (built["collisions"], built["fatal_or_serious_adjusted"]) == (1, 1.0)


def test_a_circumstance_the_police_did_not_record_is_counted_as_unknown() -> None:
    happened = [Collision(light=None, speed_limit=None, area=None)]

    [built] = _circumstances(happened=happened)

    assert (
        built["light_conditions"],
        built["speed_limit"],
        built["urban_or_rural_area"],
    ) == (UNKNOWN, UNKNOWN, UNKNOWN)
    assert built["collisions"] == 1


def test_a_time_written_another_way_fails_the_build() -> None:
    with pytest.raises(pl.exceptions.InvalidOperationError):
        _circumstances(happened=[Collision(time="8.30am")])


def test_collisions_are_counted_per_region_month_and_severity() -> None:
    happened = [
        Collision(on=date(2024, 3, 5), serious_chance=0.25, casualties=2),
        Collision(on=date(2024, 3, 30), serious_chance=0.5, casualties=1),
        Collision(on=date(2024, 4, 1), severity="fatal", casualties=3),
    ]

    built = _regions(happened=happened)

    assert built == [
        {
            "region_code": LONDON,
            "month": date(2024, 3, 1),
            "collision_severity": "slight",
            "collisions": 2,
            "fatal_or_serious_adjusted": 0.75,
            "casualties": 3,
        },
        {
            "region_code": LONDON,
            "month": date(2024, 4, 1),
            "collision_severity": "fatal",
            "collisions": 1,
            "fatal_or_serious_adjusted": 1.0,
            "casualties": 3,
        },
    ]


def test_a_collision_in_wales_or_scotland_is_placed_in_its_country() -> None:
    # The directory gives each a pseudo region, which names no area, and
    # Scotland's collisions have no LSOA
    happened = [
        Collision(district="W06000001", lsoa="W01000001"),
        Collision(district="S12000001", lsoa=None),
    ]

    assert _placed(happened=happened) == {WALES: 1, SCOTLAND: 1}


@pytest.mark.parametrize("lsoa", ["E01011111", "E01033333"])
def test_a_district_merged_since_is_placed_by_its_lsoa_of_either_census(
    lsoa: str,
) -> None:
    happened = [Collision(district="E07000001", lsoa=lsoa)]

    assert _placed(happened=happened) == {NORTH_EAST: 1}


def test_a_district_the_directory_names_places_its_collision_first() -> None:
    # Even where its LSOA is placed elsewhere, as at a boundary
    happened = [Collision(district="E09000001", lsoa="E01011111")]

    assert _placed(happened=happened) == {LONDON: 1}


def test_an_lsoa_the_directory_places_in_two_regions_is_in_the_one_of_most() -> None:
    # A district merged since, whose LSOA holds two postcodes in London and
    # one in the North East
    happened = [Collision(district="E07000001", lsoa="E01022222")]

    assert _placed(happened=happened) == {LONDON: 1}


def test_a_district_the_directory_places_in_two_regions_is_in_the_one_of_most() -> None:
    # Even where its LSOA is placed in the other
    happened = [Collision(district="E06000004", lsoa="E01066666")]

    assert _placed(happened=happened) == {NORTH_EAST: 1}


def test_an_area_split_evenly_is_in_the_region_of_the_lowest_code() -> None:
    # As majority_regions breaks a tie, so a collision is placed once
    even = (
        Postcode(
            district="E09000009", lsoa_2011=None, lsoa_2021="E01077777", region=LONDON
        ),
        Postcode(
            district="E06000009",
            lsoa_2011=None,
            lsoa_2021="E01077777",
            region=NORTH_EAST,
        ),
    )

    happened = [Collision(district="E07000001", lsoa="E01077777")]

    assert _placed_by(happened=happened, postcodes=even) == {NORTH_EAST: 1}


@pytest.mark.parametrize(
    ("district", "lsoa"),
    [
        # Neither in the directory
        ("E07000001", "E01099999"),
        # Neither known, as a collision at an airport
        ("EHEATHROW", None),
        # A district with no grid reference
        ("E09000003", "E01044444"),
    ],
)
def test_a_collision_placed_in_no_region_is_left_out(
    district: str, lsoa: str | None
) -> None:
    # The share left out is what rows_conserved bounds
    happened = [Collision(), Collision(district=district, lsoa=lsoa)]

    assert _placed(happened=happened) == {LONDON: 1}


def test_a_district_the_directory_holds_many_times_places_its_collision_once() -> None:
    # Each postcode of a district is a row of the directory
    directory = directory_of(postcodes=DIRECTORY * 3)

    built = by_region(
        road_collisions=_collisions(happened=[Collision()]),
        postcode_directory=directory,
    ).collect()

    assert built["collisions"].to_list() == [1]


@pytest.mark.parametrize(
    ("asset", "built"),
    [
        (
            BY_CIRCUMSTANCE,
            by_circumstance(road_collisions=_collisions(happened=[Collision()])),
        ),
        (
            BY_REGION,
            by_region(
                road_collisions=_collisions(happened=[Collision()]),
                postcode_directory=directory_of(postcodes=DIRECTORY),
            ),
        ),
    ],
)
def test_the_build_makes_the_columns_its_declaration_lists(
    asset: str, built: pl.LazyFrame
) -> None:
    # Their types are judged by column_type, as the example's keys are
    assert list(built.collect_schema()) == list(declared_table(asset=asset).columns)
