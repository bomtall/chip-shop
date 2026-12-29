from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.store.exported import NOTHING, exported
from fryer.ui.house_prices import BY_BAND, BY_REGION
from fryer.ui.snapshot import newest_snapshot, published, read_of
from tests.cli.fixture import SALES
from tests.run.test_discovery import POSTCODES
from tests.ui.house_prices_space import SOLD, house_prices_space

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return house_prices_space(folder=tmp_path_factory.mktemp("house_prices"))


def test_no_snapshot_is_seen_before_a_run_publishes() -> None:
    assert newest_snapshot(exported=NOTHING) is None


def test_the_newest_snapshot_is_the_run_that_published_it(space: Path) -> None:
    found = exported(root=space)

    snapshot = newest_snapshot(exported=found)

    assert snapshot is not None
    assert snapshot.run == found.runs[-1]
    assert list(snapshot.keys[BY_BAND]) == list(SOLD)


def test_an_asset_is_read_as_readers_see_it_with_what_it_was_built_from(
    space: Path,
) -> None:
    found = exported(root=space)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None

    by_region = published(
        root=space, exported=found, snapshot=snapshot, asset=BY_REGION
    )

    assert by_region is not None
    # Every synthetic sale is placed, the additional ones too
    sold = sum(len(path.read_text().splitlines()) for path in SOLD.values())
    assert by_region.frame.select(pl.col("sales").sum()).collect().item() == sold
    assert read_of(published=by_region) == {
        SALES: tuple(SOLD),
        POSTCODES: ("2026-11",),
    }
    # Each key by what it was built from, and by the versions of them it read,
    # those readers see, as no check held any
    assert by_region.built_from == {
        key: {SALES: (key,), POSTCODES: ("2026-11",)} for key in SOLD
    }
    directory = snapshot.keys[POSTCODES]["2026-11"]
    assert by_region.built_with == {
        key: {
            SALES: frozenset({snapshot.keys[SALES][key]}),
            POSTCODES: frozenset({directory}),
        }
        for key in SOLD
    }


def test_an_asset_the_snapshot_does_not_hold_is_not_read(space: Path) -> None:
    found = exported(root=space)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None

    unread = published(
        root=space,
        exported=found,
        snapshot=snapshot,
        asset="derived.price_paid_by_lsoa",
    )

    assert unread is None
