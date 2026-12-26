import csv
import io

import polars as pl

from tests.examples.golden import declared_table, every_key, fixtures

ASSET = "os.code_point_open"
# No inward code ends in these letters, so a postcode that does is no real one;
# every fixture postcode has one of them in its last two letters
UNUSED_LETTERS = frozenset("CIKMOV")
# No area's GSS code has 999 where the fixture's do
FAKE_AREA = "999"
AREA_CODES = (
    "nhs_region_code",
    "nhs_health_authority_code",
    "county_code",
    "district_code",
    "ward_code",
)
HEADERS = "Doc/Code-Point_Open_Column_Headers.csv"
# The document's names for its columns, by the name each is declared under
DECLARED = {
    "Postcode": "postcode",
    "Positional_quality_indicator": "positional_quality",
    "Eastings": "easting",
    "Northings": "northing",
    "Country_code": "country",
    "NHS_regional_HA_code": "nhs_region_code",
    "NHS_HA_code": "nhs_health_authority_code",
    "Admin_county_code": "county_code",
    "Admin_district_code": "district_code",
    "Admin_ward_code": "ward_code",
}


def test_the_fixture_has_no_real_rows() -> None:
    postcodes = every_key(asset=ASSET)

    assert all(
        UNUSED_LETTERS & set(each[-2:]) for each in postcodes["postcode"].to_list()
    )
    for name in AREA_CODES:
        assert all(FAKE_AREA in each for each in postcodes[name].drop_nulls()), name


def test_the_columns_are_declared_in_the_order_the_zip_gives_them() -> None:
    # The members of data have no header row, so they are read by position;
    # the document beside them, kept unread, names the columns in that order
    text = (fixtures(asset=ASSET)["GB"] / HEADERS).read_text(encoding="utf-8")
    _codes, names = csv.reader(io.StringIO(text))

    assert [DECLARED[name] for name in names] == list(
        declared_table(asset=ASSET).columns
    )


def test_every_member_of_data_is_read_and_no_document() -> None:
    members = sorted((fixtures(asset=ASSET)["GB"] / "Data" / "CSV").iterdir())
    rows = sum(len(each.read_bytes().splitlines()) for each in members)

    assert every_key(asset=ASSET).height == rows


def test_a_postcode_without_coordinates_is_placed_nowhere() -> None:
    postcodes = every_key(asset=ASSET)
    unplaced = postcodes.filter(pl.col("positional_quality") == "no_coordinates")

    assert unplaced.height > 0
    assert unplaced.select("easting", "northing", *AREA_CODES).null_count().row(0) == (
        unplaced.height,
    ) * (2 + len(AREA_CODES))
    placed = postcodes.filter(pl.col("positional_quality") != "no_coordinates")
    assert placed.select("easting", "northing").null_count().row(0) == (0, 0)
