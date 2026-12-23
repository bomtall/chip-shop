from typing import TYPE_CHECKING

import pytest

from fryer.core.clock import FrozenClock
from fryer.core.declaration import RAW_PREFIX, DiscoveredKeys
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.fetch.listing import keys_linked
from tests.examples.golden import (
    DATASETS,
    EXAMPLES,
    LISTING,
    build,
    collected,
    declared_table,
    every_key,
    fixtures,
    offered,
    read_golden,
)
from tests.examples.test_examples import LISTED_AT

if TYPE_CHECKING:
    from pathlib import Path

ASSET = "dft.road_collisions"
RAW = f"{RAW_PREFIX}{ASSET}"
# No police force is numbered 99, and no LSOA or local authority code has 99
# after its prefix, so no fixture row can be a real collision
FAKE_FORCE = "99"
FAKE_CODES = ("E0199", "W0199")
FAKE_AREAS = ("E06999", "W06999", "S12999")
DATA = "https://data.dft.gov.uk/road-accidents-safety-data/"
# A speed limit a self-completed report did not know
UNKNOWN_SPEED = 99


def test_the_fixture_has_no_real_rows() -> None:
    collisions = every_key(asset=ASSET)

    assert set(collisions["police_force"]) == {FAKE_FORCE}
    assert all(
        code.startswith(FAKE_CODES)
        for code in collisions["lsoa_of_accident_location"].drop_nulls()
    )
    assert all(
        area.startswith(FAKE_AREAS)
        for area in collisions["local_authority_ons_district"]
    )


def test_the_fixture_is_headed_as_the_source_is() -> None:
    for raw in fixtures(asset=ASSET).values():
        header = raw.read_text(encoding="utf-8").partition("\n")[0]
        assert header.split(",") == list(declared_table(asset=ASSET).columns)


@pytest.mark.parametrize("key", list(fixtures(asset=ASSET)))
def test_each_key_holds_only_collisions_of_its_year(key: str) -> None:
    collisions = collected(asset=ASSET, key=key, raw=fixtures(asset=ASSET)[key])

    assert set(collisions["date"].dt.year()) == {int(key)}
    assert set(collisions["collision_year"]) == {int(key)}
    assert all(index.startswith(key) for index in collisions["collision_index"])


def test_what_the_source_writes_as_minus_one_is_null() -> None:
    collisions = every_key(asset=ASSET)

    # No longer recorded, so -1 in every row the source writes from 2024 on
    assert collisions["local_authority_district"].null_count() == len(collisions)
    for name in ("first_road_number", "speed_limit", "lsoa_of_accident_location"):
        assert collisions[name].null_count() > 0, name
        assert -1 not in collisions[name].to_list(), name
    assert UNKNOWN_SPEED not in collisions["speed_limit"].to_list()


def test_a_change_to_one_field_of_the_fixture_changes_its_hash(
    tmp_path: Path,
) -> None:
    original = fixtures(asset=ASSET)["2025"]
    changed = tmp_path / original.name
    text = original.read_text(encoding="utf-8")
    changed.write_text(text.replace(",07:45,", ",07:46,", 1), encoding="utf-8")

    content = build(asset=ASSET, key="2025", raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=ASSET).content["2025"]


def test_the_listing_offers_each_final_year_and_nothing_else() -> None:
    # Not the provisional half year, the files of several years, or the other
    # tables' files of the same years
    assert offered()[RAW] == {"2024", "2025"}


def test_a_new_year_on_the_page_is_a_new_key_without_a_code_change() -> None:
    graph = load_graph(directory=DATASETS)
    declared = graph.declarations[ASSET]
    assert declared.source is not None
    assert declared.source.url is not None
    assert isinstance(declared.keys, DiscoveredKeys)
    text = (EXAMPLES / ASSET / LISTING).read_text(encoding="utf-8")
    link = f"{DATA}dft-road-casualty-statistics-collision-2025.csv"
    assert link in text
    # As the page changes each July, when a year's final data is added
    later = text.replace(link, f"{link} {link.replace('2025', '2026')}", 1)

    listing = expected_keys(
        graph=graph,
        clock=FrozenClock(at=LISTED_AT),
        discovered={
            **offered(),
            RAW: keys_linked(
                text=later, url=declared.source.url, step=declared.keys.step
            ),
        },
    )

    assert [each.key for each in listing[ASSET]] == ["2024", "2025", "2026"]
