from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.core.ids import ContentHash, RunId
from fryer.store.disk import DiskStore
from fryer.store.interface import KeyRef, StoreError
from fryer.store.lookup import ACCESS_CLASS, scan_locations

if TYPE_CHECKING:
    from pathlib import Path

# What the contract tests do not see: where the store puts things on disk
SALES = KeyRef(asset="example.sales", key="2024")
FIRST = RunId("20261011T020000Z-4f2a")
TABLE = pl.LazyFrame({"id": ["b", "a"], "price": [2, 1]})


def _names(*, directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir())


def test_what_is_published_is_read_where_fryer_read_looks(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})

    store.publish(run=FIRST, pointers={SALES: sales})

    assert _names(directory=tmp_path) == [ACCESS_CLASS]
    assert_frame_equal(
        scan_locations(locations=[tmp_path], asset=SALES.asset, at=None),
        TABLE.sort("id"),
    )


def test_the_same_rows_put_again_are_one_object_on_disk(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)

    first = store.put_table(table=TABLE, primary_key=["id"], digits={})
    second = store.put_table(table=TABLE.reverse(), primary_key=["id"], digits={})

    assert first == second
    assert _names(directory=tmp_path / ACCESS_CLASS / "objects") == [first]


def test_a_pointer_that_is_not_a_hash_is_refused_before_anything_is_written(
    tmp_path: Path,
) -> None:
    store = DiskStore(location=tmp_path)

    with pytest.raises(StoreError) as raised:
        store.publish(run=FIRST, pointers={SALES: ContentHash("../x")})

    assert "is not a SHA-256" in str(raised.value)
    assert not (tmp_path / ACCESS_CLASS / "manifests").exists()


def test_an_object_gone_since_publishing_is_reported_missing_not_raw(
    tmp_path: Path,
) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})
    store.publish(run=FIRST, pointers={SALES: sales})
    # As a partial restore or a hand deletion would leave it
    objects = tmp_path / ACCESS_CLASS / "objects"
    for folder in (objects, objects / sales):
        folder.chmod(0o700)
    (objects / sales).rename(tmp_path / "gone")

    with pytest.raises(StoreError) as raised:
        store.scan(asset=SALES.asset)

    assert f"no object {sales}" in str(raised.value)
