from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.schools import (
    COUNCIL_CODES,
    SECTORS,
    Headline,
    Level,
    Sector,
    by_area,
    percentile_of,
    percentiles,
)
from fryer.ui.schools import BY_AREA, PERCENTILES, RESULTS
from tests.derive.regions import ENGLAND, NORTH_EAST, SOUTH_EAST
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Sequence

# As the directory codes a postcode in a county and its district, one in a
# unitary authority, which has no county, and one with no grid reference
NORTH, SOUTH = NORTH_EAST, SOUTH_EAST
COUNTY, DISTRICT, UNITARY = "E10999001", "E07999001", "E06999001"


@dataclass(frozen=True, kw_only=True)
class Postcode:
    # As the directory places a postcode in a county, a district and a region
    county: str | None
    district: str | None
    region: str | None


def _directory(*, postcodes: Sequence[Postcode]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "county_code": [each.county for each in postcodes],
            "local_authority_district_code": [each.district for each in postcodes],
            "region_code": [each.region for each in postcodes],
            "country_code": [ENGLAND] * len(postcodes),
        },
        schema=dict.fromkeys(
            (*COUNCIL_CODES, "region_code", "country_code"), pl.String
        ),
    )


DIRECTORY = _directory(
    postcodes=[
        Postcode(county=COUNTY, district=DISTRICT, region=NORTH),
        Postcode(county="E99999999", district=UNITARY, region=SOUTH),
        Postcode(county=None, district=None, region=None),
    ]
)


@dataclass(frozen=True, kw_only=True)
class Result:
    urn: int
    attainment8: str
    period: str = "202526"
    council: str = COUNTY
    council_name: str = "Example County"
    school_type: str = "community_school"
    version: str = "provisional"
    breakdown: str = "total"
    pupils: str = "100"
    progress8: str = "z"
    engmath_5: str = "50.0"
    engmath_4: str = "70.0"


def _results(*, results: Sequence[Result]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "time_period": [each.period for each in results],
            "school_urn": [each.urn for each in results],
            "school_name": [f"Example School {each.urn}" for each in results],
            "new_la_code": [each.council for each in results],
            "la_name": [each.council_name for each in results],
            "establishment_type_group": [each.school_type for each in results],
            "version": [each.version for each in results],
            "breakdown": [each.breakdown for each in results],
            "pupil_count": [each.pupils for each in results],
            "attainment8_average": [each.attainment8 for each in results],
            "progress8_average": [each.progress8 for each in results],
            "engmath_95_percent": [each.engmath_5 for each in results],
            "engmath_94_percent": [each.engmath_4 for each in results],
        },
        schema_overrides={"school_urn": pl.Int64},
    )


def _ranked(*, results: Sequence[Result]) -> pl.DataFrame:
    return _ranked_by(results=results, directory=DIRECTORY)


def _ranked_by(*, results: Sequence[Result], directory: pl.LazyFrame) -> pl.DataFrame:
    return (
        percentiles(
            key_stage_4_school_performance=_results(results=results),
            postcode_directory=directory,
        )
        .collect()
        .sort("year", "school_urn")
    )


def _areas(*, results: Sequence[Result]) -> pl.DataFrame:
    return _areas_by(results=results, directory=DIRECTORY)


def _areas_by(*, results: Sequence[Result], directory: pl.LazyFrame) -> pl.DataFrame:
    return (
        by_area(
            key_stage_4_school_performance=_results(results=results),
            postcode_directory=directory,
        )
        .collect()
        .sort("year", "area_code", "measure")
    )


def test_a_school_s_row_is_of_all_its_pupils_in_the_summer_of_its_exams() -> None:
    results = [
        Result(urn=1, attainment8="48.5"),
        Result(urn=1, attainment8="44.0", breakdown="boys"),
    ]

    [ranked] = _ranked(results=results).to_dicts()

    assert ranked == {
        "year": 2026,
        "school_urn": 1,
        "school_name": "Example School 1",
        "la_code": COUNTY,
        "la_name": "Example County",
        "region_code": NORTH,
        "school_type": "community_school",
        "sector": "mainstream",
        "provisional": True,
        "pupils": 100,
        "attainment8": 48.5,
        "progress8": None,
        "engmath_5": 0.5,
        "engmath_4": 0.7,
        "attainment8_percentile": 0.5,
        "progress8_percentile": None,
        "engmath_5_percentile": 0.5,
        "engmath_4_percentile": 0.5,
    }


def test_the_build_gives_the_columns_the_declaration_declares() -> None:
    ranked = _ranked(results=[Result(urn=1, attainment8="48.5")])
    areas = _areas(results=[Result(urn=1, attainment8="48.5")])

    assert ranked.columns == list(declared_table(asset=PERCENTILES).columns)
    assert areas.columns == list(declared_table(asset=BY_AREA).columns)


def test_schools_are_ranked_within_their_year_ties_counted_half() -> None:
    # Three schools a year: two tied, below a third, then a year of others
    results = [
        Result(urn=1, attainment8="40.0"),
        Result(urn=2, attainment8="40.0"),
        Result(urn=3, attainment8="60.0"),
        Result(urn=1, attainment8="10.0", period="202425"),
        Result(urn=2, attainment8="20.0", period="202425"),
    ]

    ranked = _ranked(results=results)

    assert ranked.select("year", "school_urn", "attainment8_percentile").rows() == [
        (2025, 1, 0.25),
        (2025, 2, 0.75),
        (2026, 1, 1 / 3),
        (2026, 2, 1 / 3),
        (2026, 3, 5 / 6),
    ]


def test_a_school_without_a_value_or_not_mainstream_is_listed_but_not_ranked() -> None:
    # Neither is counted among the schools ranked
    results = [
        Result(urn=1, attainment8="40.0"),
        Result(urn=2, attainment8="60.0"),
        Result(urn=3, attainment8="c"),
        Result(urn=4, attainment8="90.0", school_type="community_special_school"),
        Result(urn=5, attainment8="80.0", school_type="independent_schools"),
    ]

    ranked = _ranked(results=results)

    assert ranked.select(
        "school_urn", "sector", "attainment8", "attainment8_percentile"
    ).rows() == [
        (1, Sector.MAINSTREAM, 40.0, 0.25),
        (2, Sector.MAINSTREAM, 60.0, 0.75),
        (3, Sector.MAINSTREAM, None, None),
        (4, Sector.SPECIAL, 90.0, None),
        (5, Sector.INDEPENDENT, 80.0, None),
    ]


@pytest.mark.parametrize("marker", ["c", "u", "z"])
def test_a_marker_is_no_value(marker: str) -> None:
    results = [Result(urn=1, attainment8="48.5", pupils=marker, engmath_5=marker)]

    [ranked] = _ranked(results=results).to_dicts()

    assert (ranked["pupils"], ranked["engmath_5"]) == (None, None)
    assert ranked["engmath_5_percentile"] is None


def test_text_that_is_neither_a_number_nor_a_marker_fails_the_build() -> None:
    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _ranked(results=[Result(urn=1, attainment8="x")])

    assert "conversion from `str` to `f64` failed" in str(raised.value)


def test_every_type_the_results_declare_is_in_a_sector() -> None:
    mapped = declared_table(asset=RESULTS).columns["establishment_type_group"]

    assert mapped.map is not None
    assert set(SECTORS) == set(mapped.map.values())


def test_a_type_in_no_sector_fails_the_build() -> None:
    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _ranked(results=[Result(urn=1, attainment8="48.5", school_type="new_type")])

    assert "replace_strict" in str(raised.value)


def test_a_council_is_placed_by_its_county_or_by_its_own_district() -> None:
    # A pseudo county names no area, so is never a council's
    results = [
        Result(urn=1, attainment8="40.0"),
        Result(urn=2, attainment8="50.0", council=UNITARY, council_name="Unitary"),
        Result(urn=3, attainment8="60.0", council="E99999999", council_name="None"),
    ]

    ranked = _ranked(results=results)

    assert ranked.select("school_urn", "region_code").rows() == [
        (1, NORTH),
        (2, SOUTH),
        (3, None),
    ]


def test_a_council_the_directory_places_in_two_regions_counts_its_schools_once() -> (
    None
):
    # Two of its postcodes in the north and one in the south, so it is in the
    # north, and no school is listed twice nor counted in both regions
    split = _directory(
        postcodes=[
            Postcode(county=COUNTY, district=DISTRICT, region=NORTH),
            Postcode(county=COUNTY, district=DISTRICT, region=NORTH),
            Postcode(county=COUNTY, district="E07999002", region=SOUTH),
        ]
    )
    results = [Result(urn=urn, attainment8=f"{40 + urn}.0") for urn in (1, 2, 3)]

    ranked = _ranked_by(results=results, directory=split)
    areas = _areas_by(results=results, directory=split).filter(
        pl.col("measure") == Headline.ATTAINMENT8
    )

    assert ranked.select("school_urn", "region_code").rows() == [
        (1, NORTH),
        (2, NORTH),
        (3, NORTH),
    ]
    assert ranked[
        percentile_of(measure=Headline.ATTAINMENT8)
    ].to_list() == pytest.approx([1 / 6, 1 / 2, 5 / 6])
    assert areas.select("level", "area_code", "schools").rows() == [
        (Level.LOCAL_AUTHORITY, COUNTY, 3),
        (Level.REGION, NORTH, 3),
    ]


def test_a_council_whose_code_changed_keeps_its_newest_year_s() -> None:
    # As Sheffield's did, which the directory holds under its new code alone
    results = [
        Result(urn=1, attainment8="40.0", council="E10999009", period="202425"),
        Result(urn=1, attainment8="44.0"),
    ]

    ranked = _ranked(results=results)

    assert ranked.select("year", "la_code", "region_code").rows() == [
        (2025, COUNTY, NORTH),
        (2026, COUNTY, NORTH),
    ]


def test_each_measure_is_ranked_and_shares_are_kept_as_shares() -> None:
    results = [
        Result(urn=1, attainment8="40.0", progress8="0.5", engmath_5="40.0"),
        Result(urn=2, attainment8="50.0", progress8="-0.5", engmath_5="60.0"),
    ]

    ranked = _ranked(results=results)

    assert ranked.select(
        "progress8", percentile_of(measure=Headline.PROGRESS8), "engmath_5"
    ).rows() == [(0.5, 0.75, 0.4), (-0.5, 0.25, 0.6)]


def test_areas_have_the_median_percentile_of_their_ranked_schools() -> None:
    # A council in no region counts in its council alone; a measure no
    # school was ranked on has no row
    results = [
        Result(urn=1, attainment8="40.0"),
        Result(urn=2, attainment8="50.0"),
        Result(urn=3, attainment8="60.0", council=UNITARY, council_name="Unitary"),
        Result(urn=4, attainment8="70.0", council="E10999008", council_name="Q"),
    ]

    areas = _areas(results=results).filter(pl.col("measure") == Headline.ATTAINMENT8)

    assert areas.rows() == [
        (2026, Level.LOCAL_AUTHORITY, UNITARY, Headline.ATTAINMENT8, 1, 0.625),
        (2026, Level.LOCAL_AUTHORITY, COUNTY, Headline.ATTAINMENT8, 2, 0.25),
        (2026, Level.LOCAL_AUTHORITY, "E10999008", Headline.ATTAINMENT8, 1, 0.875),
        (2026, Level.REGION, NORTH, Headline.ATTAINMENT8, 2, 0.25),
        (2026, Level.REGION, SOUTH, Headline.ATTAINMENT8, 1, 0.625),
    ]
    assert Headline.PROGRESS8 not in set(_areas(results=results)["measure"])
