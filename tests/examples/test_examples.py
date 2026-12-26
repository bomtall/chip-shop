from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.clock import FrozenClock
from fryer.core.golden import GOLDEN
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from tests.examples.golden import (
    ASSETS,
    DATASETS,
    EXAMPLES,
    STALE,
    build,
    declaration,
    every_key,
    fixtures,
    golden_text,
    offered,
    read_golden,
)

if TYPE_CHECKING:
    from pathlib import Path

KEYS = [(asset, key) for asset in ASSETS for key in fixtures(asset=asset)]
# Any fixed time after every fixture key, so the keys listed do not change
LISTED_AT = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)


def test_every_dataset_that_fetches_has_an_example() -> None:
    graph = load_graph(directory=DATASETS)

    fetched = [
        name for name, each in graph.declarations.items() if each.source is not None
    ]

    assert sorted(fetched) == ASSETS


def test_every_dataset_has_an_example() -> None:
    # Only an example's golden can declare a change to a dataset's output, so
    # a dataset without one could change unseen
    graph = load_graph(directory=DATASETS)

    assert sorted(graph.declarations) == ASSETS


@pytest.mark.parametrize("asset", ASSETS)
def test_each_fixture_key_is_a_key_of_its_asset(asset: str) -> None:
    listing = expected_keys(
        graph=load_graph(directory=DATASETS),
        clock=FrozenClock(at=LISTED_AT),
        discovered=offered(),
    )

    keys = {each.key for each in listing[asset]}
    assert set(fixtures(asset=asset)) <= keys


@pytest.mark.parametrize("asset", ASSETS)
def test_a_golden_lists_each_key_of_its_fixture(asset: str) -> None:
    listed = list(read_golden(asset=asset).content)

    path = EXAMPLES / asset / GOLDEN
    assert listed == list(fixtures(asset=asset)), f"{path} {STALE}"


@pytest.mark.parametrize("asset", ASSETS)
def test_a_golden_is_written_as_regenerating_writes_it(asset: str) -> None:
    golden = read_golden(asset=asset)

    path = EXAMPLES / asset / GOLDEN
    written = path.read_text(encoding="utf-8")
    assert written == golden_text(golden=golden), f"{path} {STALE}"


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_each_key_of_an_example_builds_to_its_golden_hash(
    tmp_path: Path, asset: str, key: str
) -> None:
    content = build(
        asset=asset, key=key, raw=fixtures(asset=asset)[key], location=tmp_path
    )

    path = EXAMPLES / asset / GOLDEN
    assert content == read_golden(asset=asset).content[key], f"{path} {STALE}"


@pytest.mark.parametrize("asset", ASSETS)
def test_an_example_shows_every_code_of_every_mapped_column(asset: str) -> None:
    table = declaration(asset=asset).table
    assert table is not None
    built = every_key(asset=asset)

    for name, column in table.columns.items():
        if column.map is not None:
            assert set(built[name].drop_nulls()) == set(column.map.values()), name
