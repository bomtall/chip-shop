from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.crime import by_lsoa, by_outcome, by_region

if TYPE_CHECKING:
    from collections.abc import Callable

ENGLAND, LONDON, SOUTH_EAST, WALES = "E92000001", "E12000007", "E12000008", "W92000004"
MET, KENT = "metropolitan_police_service", "kent_police"
JANUARY, FEBRUARY = date(2014, 1, 1), date(2014, 2, 1)


@dataclass(frozen=True, kw_only=True)
class Postcode:
    # As the directory places a postcode: in an LSOA of each census, and a
    # region, a pseudo one in Wales, or none without a grid reference
    lsoa_2021: str | None
    lsoa_2011: str | None
    region: str | None
    country: str = ENGLAND


@dataclass(frozen=True, kw_only=True)
class Crime:
    lsoa: str | None
    month: date = JANUARY
    force: str = MET
    crime_type: str = "burglary"
    outcome: str | None = "Under investigation"


def _directory(*, postcodes: list[Postcode]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "lsoa_2021_code": [each.lsoa_2021 for each in postcodes],
            "lsoa_2011_code": [each.lsoa_2011 for each in postcodes],
            "region_code": [each.region for each in postcodes],
            "country_code": [each.country for each in postcodes],
        },
        schema=dict.fromkeys(
            ("lsoa_2021_code", "lsoa_2011_code", "region_code", "country_code"),
            pl.String,
        ),
    )


def _crimes(*, crimes: list[Crime]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "month": [each.month for each in crimes],
            "reported_by": [each.force for each in crimes],
            "lsoa_code": [each.lsoa for each in crimes],
            "crime_type": [each.crime_type for each in crimes],
            "last_outcome_category": [each.outcome for each in crimes],
        },
        schema={
            "month": pl.Date,
            "reported_by": pl.String,
            "lsoa_code": pl.String,
            "crime_type": pl.String,
            "last_outcome_category": pl.String,
        },
    )


# An LSOA of London, one of 2011 split since, one in Wales, and one on the
# edge of the South East with a postcode the directory places in London
POSTCODES = [
    Postcode(lsoa_2021="E01000001", lsoa_2011="E01000001", region=LONDON),
    Postcode(lsoa_2021="E01035001", lsoa_2011="E01000002", region=LONDON),
    Postcode(
        lsoa_2021="W01000001", lsoa_2011="W01000001", region="W99999999", country=WALES
    ),
    Postcode(lsoa_2021="E01000003", lsoa_2011="E01000003", region=SOUTH_EAST),
    Postcode(lsoa_2021="E01000003", lsoa_2011="E01000003", region=SOUTH_EAST),
    Postcode(lsoa_2021="E01000003", lsoa_2011="E01000003", region=LONDON),
    Postcode(lsoa_2021=None, lsoa_2011="E01000001", region=None),
]


type Build = Callable[..., pl.LazyFrame]


def _built(*, build: Build, crimes: list[Crime]) -> list[dict[str, object]]:
    frame = build(
        street_crime=_crimes(crimes=crimes),
        postcode_directory=_directory(postcodes=POSTCODES),
    )
    return frame.collect().sort(pl.all()).to_dicts()


def test_crimes_are_counted_per_month_region_force_and_type() -> None:
    crimes = [
        Crime(lsoa="E01000001"),
        Crime(lsoa="E01000001"),
        Crime(lsoa="E01000001", crime_type="robbery"),
        Crime(lsoa="E01000001", force=KENT),
        Crime(lsoa="E01000001", month=FEBRUARY),
    ]

    built = _built(build=by_region, crimes=crimes)

    assert built == [
        {
            "month": JANUARY,
            "region_code": LONDON,
            "reported_by": KENT,
            "crime_type": "burglary",
            "crimes": 1,
        },
        {
            "month": JANUARY,
            "region_code": LONDON,
            "reported_by": MET,
            "crime_type": "burglary",
            "crimes": 2,
        },
        {
            "month": JANUARY,
            "region_code": LONDON,
            "reported_by": MET,
            "crime_type": "robbery",
            "crimes": 1,
        },
        {
            "month": FEBRUARY,
            "region_code": LONDON,
            "reported_by": MET,
            "crime_type": "burglary",
            "crimes": 1,
        },
    ]


def test_an_lsoa_of_either_census_is_placed() -> None:
    crimes = [Crime(lsoa="E01000002"), Crime(lsoa="E01035001")]

    built = _built(build=by_region, crimes=crimes)

    assert [(row["region_code"], row["crimes"]) for row in built] == [(LONDON, 2)]


def test_a_crime_in_wales_is_placed_in_its_country() -> None:
    built = _built(build=by_region, crimes=[Crime(lsoa="W01000001")])

    assert [row["region_code"] for row in built] == [WALES]


def test_an_lsoa_is_placed_once_in_the_region_holding_most_of_its_postcodes() -> None:
    built = _built(build=by_region, crimes=[Crime(lsoa="E01000003")])

    assert [(row["region_code"], row["crimes"]) for row in built] == [(SOUTH_EAST, 1)]


def test_an_lsoa_split_evenly_between_regions_is_placed_in_the_lowest() -> None:
    even = [
        Postcode(lsoa_2021="E01000009", lsoa_2011=None, region=SOUTH_EAST),
        Postcode(lsoa_2021="E01000009", lsoa_2011=None, region=LONDON),
    ]

    built = by_region(
        street_crime=_crimes(crimes=[Crime(lsoa="E01000009")]),
        postcode_directory=_directory(postcodes=even),
    ).collect()

    assert built["region_code"].to_list() == [LONDON]


def test_a_crime_in_no_region_is_left_out() -> None:
    # No LSOA, as in Northern Ireland or with no location, or one the
    # directory does not hold
    crimes = [Crime(lsoa=None), Crime(lsoa="E01999999"), Crime(lsoa="E01000001")]

    built = _built(build=by_region, crimes=crimes)

    assert [row["crimes"] for row in built] == [1]


def test_a_year_is_counted_per_lsoa_and_type_with_its_region() -> None:
    crimes = [
        Crime(lsoa="E01000001"),
        Crime(lsoa="E01000001", month=FEBRUARY),
        Crime(lsoa="E01000002", crime_type="anti_social_behaviour", outcome=None),
    ]

    built = _built(build=by_lsoa, crimes=crimes)

    assert built == [
        {
            "year": 2014,
            "lsoa_code": "E01000001",
            "region_code": LONDON,
            "crime_type": "burglary",
            "crimes": 2,
        },
        {
            "year": 2014,
            "lsoa_code": "E01000002",
            "region_code": LONDON,
            "crime_type": "anti_social_behaviour",
            "crimes": 1,
        },
    ]


def test_only_crimes_with_an_outcome_are_counted_by_it() -> None:
    crimes = [
        Crime(lsoa="E01000001"),
        Crime(lsoa="E01000001", month=FEBRUARY),
        Crime(lsoa="E01000001", outcome="Awaiting court outcome"),
        Crime(lsoa="E01000001", crime_type="anti_social_behaviour", outcome=None),
    ]

    built = _built(build=by_outcome, crimes=crimes)

    assert built == [
        {
            "year": 2014,
            "region_code": LONDON,
            "crime_type": "burglary",
            "last_outcome_category": "Awaiting court outcome",
            "crimes": 1,
        },
        {
            "year": 2014,
            "region_code": LONDON,
            "crime_type": "burglary",
            "last_outcome_category": "Under investigation",
            "crimes": 2,
        },
    ]
