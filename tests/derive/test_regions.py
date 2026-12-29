from fryer.derive.regions import REGION, majority_regions
from tests.derive.regions import (
    LONDON,
    LSOA_COLUMNS,
    SOUTH_EAST,
    WALES,
    WALES_PSEUDO,
    Postcode,
    directory_of,
)

CODE = "area_code"


def _placed(*, postcodes: list[Postcode]) -> dict[str, str]:
    placed = majority_regions(
        postcode_directory=directory_of(postcodes=postcodes),
        columns=LSOA_COLUMNS,
        code=CODE,
    ).collect()
    assert placed.columns == [CODE, REGION]
    # One region a code, so a join on it never multiplies a row
    assert placed[CODE].is_unique().all()
    return dict(zip(placed[CODE], placed[REGION], strict=True))


def test_an_area_is_placed_in_the_region_holding_most_of_its_postcodes() -> None:
    split = [
        Postcode(lsoa_2021="E01000003", lsoa_2011=None, region=SOUTH_EAST),
        Postcode(lsoa_2021="E01000003", lsoa_2011=None, region=SOUTH_EAST),
        Postcode(lsoa_2021="E01000003", lsoa_2011=None, region=LONDON),
    ]

    assert _placed(postcodes=split) == {"E01000003": SOUTH_EAST}


def test_an_area_split_evenly_between_two_regions_is_placed_in_the_lowest() -> None:
    even = [
        Postcode(lsoa_2021="E01000009", lsoa_2011=None, region=SOUTH_EAST),
        Postcode(lsoa_2021="E01000009", lsoa_2011=None, region=LONDON),
    ]

    assert _placed(postcodes=even) == {"E01000009": LONDON}
    assert _placed(postcodes=even[::-1]) == {"E01000009": LONDON}


def test_the_codes_of_every_column_are_placed_by_their_postcodes() -> None:
    # An LSOA of 2011 split in two by 2021, and a postcode in Wales, whose
    # pseudo region its country's code stands in for
    postcodes = [
        Postcode(lsoa_2021="E01035001", lsoa_2011="E01000002", region=LONDON),
        Postcode(lsoa_2021="E01035002", lsoa_2011="E01000002", region=LONDON),
        Postcode(
            lsoa_2021="W01000001",
            lsoa_2011="W01000001",
            region=WALES_PSEUDO,
            country=WALES,
        ),
    ]

    assert _placed(postcodes=postcodes) == {
        "E01000002": LONDON,
        "E01035001": LONDON,
        "E01035002": LONDON,
        "W01000001": WALES,
    }


def test_a_postcode_with_no_grid_reference_places_nothing() -> None:
    # It has no region, so its area is placed by the others, or not at all
    postcodes = [
        Postcode(lsoa_2021="E01000001", lsoa_2011=None, region=None),
        Postcode(lsoa_2021="E01000001", lsoa_2011=None, region=None),
        Postcode(lsoa_2021="E01000001", lsoa_2011=None, region=LONDON),
        Postcode(lsoa_2021="E01000004", lsoa_2011=None, region=None),
    ]

    assert _placed(postcodes=postcodes) == {"E01000001": LONDON}


def test_a_code_of_one_column_is_placed_alone() -> None:
    postcodes = [Postcode(lsoa_2021="E01000001", lsoa_2011="E01000005", region=LONDON)]

    placed = majority_regions(
        postcode_directory=directory_of(postcodes=postcodes),
        columns=("lsoa_2011_code",),
        code=CODE,
    ).collect()

    assert placed.rows() == [("E01000005", LONDON)]
