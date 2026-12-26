import json
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.clock import FrozenClock
from fryer.core.declaration import RAW_PREFIX, DiscoveredKeys
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.fetch.listing import offered as listing_offers
from fryer.run.build import configured
from tests.examples.golden import (
    DATASETS,
    EXAMPLES,
    LISTING,
    build,
    declaration,
    declared_table,
    every_key,
    fixtures,
    offered,
    read_golden,
)
from tests.examples.test_examples import LISTED_AT
from tests.examples.zipped import overlaid, served

if TYPE_CHECKING:
    from fryer.core.declaration import Source, Table

ASSET = "ons.postcode_directory"
RAW = f"{RAW_PREFIX}{ASSET}"
KEY = "2026-11"
MEMBER = "Data/ONSPD_NOV_2026_UK.csv"
# The same rows, cut by postcode area, beside the member read
BY_AREA = "Data/multi_csv/ONSPD_NOV_2026_UK_QA.csv"
# No UK postcode starts with Q, so no fixture row can be a real postcode
FAKE_AREA = "Q"
ITEMS = "https://www.arcgis.com/sharing/rest/content/items/"
NOVEMBER = "00000000000000000000000000002611"
FEBRUARY = "00000000000000000000000000002702"
# Where a postcode is, null where it has no grid reference
PLACED = ("easting", "northing", "latitude", "longitude")
# Two of the areas it is in, null too where it has none, except in the Channel
# Islands and the Isle of Man, which are in a pseudo area of each kind
AREAS = ("local_authority_district_code", "lsoa_2021_code")
ENGLAND = "E92000001"


def _source() -> Source:
    source = declaration(asset=ASSET).source
    assert source is not None
    return source


def _keys() -> DiscoveredKeys:
    keys = declaration(asset=ASSET).keys
    assert isinstance(keys, DiscoveredKeys)
    return keys


def _listing() -> dict[str, object]:
    return json.loads((EXAMPLES / ASSET / LISTING).read_text(encoding="utf-8"))


def test_the_fixture_has_no_real_rows() -> None:
    postcodes = every_key(asset=ASSET)

    assert all(each.startswith(FAKE_AREA) for each in postcodes["postcode"])


def test_the_fixture_is_headed_as_the_source_is() -> None:
    fixture = fixtures(asset=ASSET)[KEY]
    header = (fixture / MEMBER).read_bytes().partition(b"\r\n")[0].decode()

    assert header.split(",") == list(
        declared_table(asset=ASSET).source_names().values()
    )


def test_only_the_whole_directory_is_read_not_its_areas_beside_it() -> None:
    fixture = fixtures(asset=ASSET)[KEY]
    rows = (fixture / MEMBER).read_bytes().count(b"\r\n") - 1

    assert (fixture / BY_AREA).is_file()
    assert len(every_key(asset=ASSET)) == rows


def test_a_postcode_with_no_grid_reference_is_placed_nowhere() -> None:
    postcodes = every_key(asset=ASSET)
    unplaced = postcodes.filter(pl.col("grid_reference") == "none")

    # As the source writes 99.999999 and 0.000000 for where it is
    assert unplaced.select(PLACED).null_count().row(0) == (len(unplaced),) * 4
    english = unplaced.filter(pl.col("country_code") == ENGLAND)
    assert english.select(AREAS).null_count().row(0) == (len(english),) * 2
    assert len(english) < len(unplaced)
    placed = postcodes.filter(pl.col("grid_reference") != "none")
    assert placed.select(*PLACED, *AREAS).null_count().sum_horizontal().item() == 0


def test_an_index_that_does_not_cover_a_postcode_is_null() -> None:
    postcodes = every_key(asset=ASSET)
    english = postcodes.filter(pl.col("country_code") == ENGLAND)

    assert postcodes["imd_2025_rank"].null_count() > 0
    assert 0 not in postcodes["imd_2025_rank"].to_list()
    assert english["imd_2025_rank"].null_count() == 0


def _collected(*, table: Table, raw: Path) -> pl.DataFrame:
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        with configured(
            source=_source(),
            table=table,
            key=KEY,
            raw=served(raw=raw, into=work),
            work=work,
        ) as frame:
            return frame.collect()


def test_one_declaration_reads_a_release_before_a_rename_and_one_after(
    tmp_path: Path,
) -> None:
    # The change a new release that renames a column asks for: its new header
    # declared beside the old, so every release already read still builds
    table = declared_table(asset=ASSET)
    district = "local_authority_district_code"
    renamed = table.model_copy(
        update={
            "columns": {
                **table.columns,
                district: table.columns[district].model_copy(
                    update={"also_named": ("lad27cd",)}
                ),
            }
        }
    )
    fixture = fixtures(asset=ASSET)[KEY]
    variant = EXAMPLES / ASSET / "corrupted" / "a_column_renamed_in_a_new_release"

    before = _collected(table=renamed, raw=fixture)
    after = _collected(
        table=renamed, raw=overlaid(variant=variant, fixture=fixture, into=tmp_path)
    )

    assert before.equals(after)
    assert before.equals(_collected(table=table, raw=fixture))


def test_a_change_to_one_field_of_the_fixture_changes_its_hash(
    tmp_path: Path,
) -> None:
    fixture = fixtures(asset=ASSET)[KEY]
    changed = tmp_path / "variant" / KEY
    (changed / MEMBER).parent.mkdir(parents=True)
    text = (fixture / MEMBER).read_bytes().decode()
    (changed / MEMBER).write_bytes(text.replace("51.500001", "51.500002", 1).encode())

    content = build(
        asset=ASSET,
        key=KEY,
        raw=overlaid(variant=changed, fixture=fixture, into=tmp_path),
        location=tmp_path / "store",
    )

    assert content != read_golden(asset=ASSET).content[KEY]


def test_the_listing_offers_each_release_from_the_start_at_its_item() -> None:
    # Not the user guides, nor the releases before the start, whether named
    # with _UK.zip or otherwise
    found = listing_offers(
        text=(EXAMPLES / ASSET / LISTING).read_text(encoding="utf-8"),
        source=_source(),
        keys=_keys(),
    )

    assert found == {KEY: f"{ITEMS}{NOVEMBER}/data"}
    assert offered()[RAW] == {KEY}


def test_a_new_release_in_the_search_is_a_new_key_without_a_code_change() -> None:
    listing = _listing()
    results = listing["results"]
    assert isinstance(results, list)
    # As the search answers each quarter, when a release is published
    later = {
        **listing,
        "results": [
            {
                "id": FEBRUARY,
                "owner": "ONSGeography_data",
                "title": "ONS Postcode Directory (February 2027)",
                "name": "ONSPD_FEB_2027_UK.zip",
                "type": "CSV Collection",
            },
            *results,
        ],
    }
    graph = load_graph(directory=DATASETS)

    found = listing_offers(text=json.dumps(later), source=_source(), keys=_keys())
    keys = expected_keys(
        graph=graph,
        clock=FrozenClock(at=LISTED_AT),
        discovered={**offered(), RAW: frozenset(found)},
    )

    assert [each.key for each in keys[ASSET]] == [KEY, "2027-02"]
    assert found["2027-02"] == f"{ITEMS}{FEBRUARY}/data"
