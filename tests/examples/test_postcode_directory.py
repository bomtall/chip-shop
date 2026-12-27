import json
import tempfile
from enum import StrEnum, auto
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.core.clock import FrozenClock
from fryer.core.data_id import config_hash
from fryer.core.declaration import (
    RAW_PREFIX,
    Column,
    DiscoveredKeys,
    DType,
    ItemListing,
)
from fryer.core.frozen import FrozenModel
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.fetch.listing import offered as listing_offers
from fryer.run.build import configured
from tests.examples.golden import (
    DATASETS,
    EXAMPLES,
    LISTING,
    build,
    collected,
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
    from fryer.core.declaration import Key, Source, Table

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
AUGUST = "00000000000000000000000000002608"
MAY = "00000000000000000000000000002605"
AUGUST_2025 = "00000000000000000000000000002508"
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


def _header(*, key: Key) -> list[str]:
    [member] = (fixtures(asset=ASSET)[key] / "Data").glob("ONSPD_*_UK.csv")
    return member.read_bytes().partition(b"\r\n")[0].decode().split(",")


def test_the_fixture_is_headed_as_the_source_is() -> None:
    assert _header(key=KEY) == list(declared_table(asset=ASSET).source_names().values())


# How each earlier release's header differs from November 2026's, as the
# source's were read on 2026-12-26: a release before August 2026 lacks its
# last two columns, and each names some areas by an earlier year. By
# November's name, the name each column had before the release that renamed it
ADDED_IN_AUGUST = ["oac21ind", "imd25ind"]
RENAMED_IN_NOVEMBER = {"ced26cd": "ced25cd", "bua26cd": "bua24cd"}
RENAMED_IN_AUGUST = {
    **RENAMED_IN_NOVEMBER,
    "cty26cd": "cty25cd",
    "lad26cd": "lad25cd",
    "wd26cd": "wd25cd",
    "parncp26cd": "parncp25cd",
    "ctry26cd": "ctry25cd",
    "rgn26cd": "rgn25cd",
}
RENAMED_IN_MAY = {
    **RENAMED_IN_AUGUST,
    "sicbl26cd": "sicbl24cd",
    "cal26cd": "cal24cd",
    "icb26cd": "icb23cd",
}


class Header(FrozenModel):
    # How a release's header differs from November 2026's
    renamed: dict[str, str]
    lacks: list[str]


HEADED = {
    "2026-08": Header(renamed=RENAMED_IN_NOVEMBER, lacks=[]),
    "2026-05": Header(renamed=RENAMED_IN_AUGUST, lacks=ADDED_IN_AUGUST),
    "2025-08": Header(renamed=RENAMED_IN_MAY, lacks=ADDED_IN_AUGUST),
}


@pytest.mark.parametrize("key", list(HEADED))
def test_each_earlier_fixture_is_headed_as_its_release_is(key: Key) -> None:
    header = HEADED[key]

    assert _header(key=key) == [
        header.renamed.get(name, name)
        for name in _header(key=KEY)
        if name not in header.lacks
    ]


def test_each_header_since_the_start_has_a_fixture() -> None:
    # August 2025 to February 2026 are headed alike, so the start, the oldest
    # key read, stands for the three
    listing = _keys().listing
    assert isinstance(listing, ItemListing)

    assert list(fixtures(asset=ASSET)) == sorted([*HEADED, KEY])
    assert listing.start == min(HEADED)


@pytest.mark.parametrize("key", list(HEADED))
def test_each_release_builds_under_the_one_declaration(key: Key) -> None:
    built = collected(asset=ASSET, key=key, raw=fixtures(asset=ASSET)[key])
    november = collected(asset=ASSET, key=KEY, raw=fixtures(asset=ASSET)[KEY])
    table = declared_table(asset=ASSET)
    absent = [
        name for name, column in table.columns.items() if not column.held_in(key=key)
    ]

    # The same rows as November's, the columns its file lacks null, so every
    # release has one schema
    assert built.schema == november.schema
    assert built.drop(absent).equals(november.drop(absent))
    assert built.select(absent).null_count().row(0) == (len(built),) * len(absent)
    assert [table.columns[name].source_name for name in absent] == HEADED[key].lacks


class Declared(StrEnum):
    # What a release's header asks its columns to declare
    ALSO_NAMED = auto()
    FIRST_KEY = auto()


def _undeclared(*, field: Declared) -> Table:
    # The declaration with no column's earlier names, or no column's range
    table = declared_table(asset=ASSET)
    return table.model_copy(
        update={
            "columns": {
                name: column.model_copy(
                    update={field: Column.model_fields[field].default}
                )
                for name, column in table.columns.items()
            }
        }
    )


def test_an_earlier_release_fails_without_what_its_header_declares() -> None:
    may = fixtures(asset=ASSET)["2026-05"]

    with pytest.raises(CleanError) as unnamed:
        _collected(table=_undeclared(field=Declared.ALSO_NAMED), raw=may, key="2026-05")
    with pytest.raises(CleanError) as unranged:
        _collected(table=_undeclared(field=Declared.FIRST_KEY), raw=may, key="2026-05")

    # Read by November's names, which May's header does not have
    assert "lad26cd, wd26cd" in str(unnamed.value)
    assert "not in the table" in str(unnamed.value)
    assert "oac21ind, imd25ind" in str(unranged.value)


def test_only_the_whole_directory_is_read_not_its_areas_beside_it() -> None:
    fixture = fixtures(asset=ASSET)[KEY]
    rows = (fixture / MEMBER).read_bytes().count(b"\r\n") - 1

    assert (fixture / BY_AREA).is_file()
    assert len(collected(asset=ASSET, key=KEY, raw=fixture)) == rows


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
    # In a release that has the index, as November's does
    postcodes = collected(asset=ASSET, key=KEY, raw=fixtures(asset=ASSET)[KEY])
    english = postcodes.filter(pl.col("country_code") == ENGLAND)

    assert postcodes["imd_2025_rank"].null_count() > 0
    assert 0 not in postcodes["imd_2025_rank"].to_list()
    assert english["imd_2025_rank"].null_count() == 0


def _collected(*, table: Table, raw: Path, key: Key) -> pl.DataFrame:
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        with configured(
            source=_source(),
            table=table,
            key=key,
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

    before = _collected(table=renamed, raw=fixture, key=KEY)
    after = _collected(
        table=renamed,
        raw=overlaid(variant=variant, fixture=fixture, into=tmp_path),
        key=KEY,
    )

    assert before.equals(after)
    assert before.equals(_collected(table=table, raw=fixture, key=KEY))


# An invented later release, as a real one changes its header: it drops the
# travel to work areas of 2015 and adds those of 2025, every other column as
# November's
LATER = "2027-02"
RELEASE = EXAMPLES / ASSET / "releases" / LATER
DROPPED = "travel_to_work_area_code"
ADDED = "travel_to_work_area_2025_code"


def _declared_across_releases() -> Table:
    # The change a new release that adds and drops columns asks for: each
    # column declared absent from the keys whose files do not have it
    table = declared_table(asset=ASSET)
    return table.model_copy(
        update={
            "columns": {
                **table.columns,
                DROPPED: table.columns[DROPPED].model_copy(update={"last_key": KEY}),
                ADDED: Column(dtype=DType.STR, source_name="ttwa25cd", first_key=LATER),
            }
        }
    )


def test_one_declaration_reads_releases_that_add_and_drop_columns() -> None:
    table = _declared_across_releases()

    before = _collected(table=table, raw=fixtures(asset=ASSET)[KEY], key=KEY)
    after = _collected(table=table, raw=RELEASE, key=LATER)

    # One schema for every release, each column null where its file lacks it
    assert before.schema == after.schema
    assert before[ADDED].null_count() == len(before)
    assert after[DROPPED].null_count() == len(after)
    assert before.drop(ADDED).equals(
        _collected(
            table=declared_table(asset=ASSET), raw=fixtures(asset=ASSET)[KEY], key=KEY
        )
    )
    assert after.drop(DROPPED, ADDED).equals(before.drop(DROPPED, ADDED))
    assert after[ADDED].null_count() == 0


def test_a_release_whose_columns_its_declaration_does_not_give_fails() -> None:
    # Until a release's added and dropped columns are declared, it fails
    # naming them; and a key declared without a column that has it fails too
    with pytest.raises(CleanError) as unknown:
        _collected(table=declared_table(asset=ASSET), raw=RELEASE, key=LATER)
    with pytest.raises(CleanError) as unexpected:
        _collected(table=_declared_across_releases(), raw=RELEASE, key=KEY)

    assert "ttwa15cd not in the table" in str(unknown.value)
    assert f"the source has ttwa25cd, declared absent from key {KEY}" in str(
        unexpected.value
    )


def _ended(*, last_key: str) -> Table:
    # The column the later release drops, declared absent after last_key
    table = declared_table(asset=ASSET)
    ended = table.columns[DROPPED].model_copy(update={"last_key": last_key})
    return table.model_copy(update={"columns": {**table.columns, DROPPED: ended}})


def test_a_column_added_or_dropped_rebuilds_the_releases_already_read() -> None:
    # Where a column's files end decides what a key holds, so every key is
    # rebuilt once, coming out as before while the range is declared right
    declared = declaration(asset=ASSET)

    for table in (_declared_across_releases(), _ended(last_key=KEY)):
        assert config_hash(
            declaration=declared.model_copy(update={"table": table})
        ) != config_hash(declaration=declared)


def test_a_range_narrowed_past_a_release_already_read_fails_its_rebuild() -> None:
    # Declared to end before a key whose file has the column, the key is
    # rebuilt and refused, rather than keep values its declaration denies
    with pytest.raises(CleanError) as refused:
        _collected(
            table=_ended(last_key="2026-08"), raw=fixtures(asset=ASSET)[KEY], key=KEY
        )

    assert f"the source has ttwa15cd, declared absent from key {KEY}" in str(
        refused.value
    )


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

    assert found == {
        "2025-08": f"{ITEMS}{AUGUST_2025}/data",
        "2026-05": f"{ITEMS}{MAY}/data",
        "2026-08": f"{ITEMS}{AUGUST}/data",
        KEY: f"{ITEMS}{NOVEMBER}/data",
    }
    assert offered()[RAW] == set(fixtures(asset=ASSET))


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

    assert [each.key for each in keys[ASSET]] == [*fixtures(asset=ASSET), "2027-02"]
    assert found["2027-02"] == f"{ITEMS}{FEBRUARY}/data"
