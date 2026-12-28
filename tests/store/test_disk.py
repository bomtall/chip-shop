from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.core.ids import ContentHash, RunId
from fryer.store.disk import DiskStore
from fryer.store.interface import KeyRef, StoreError
from fryer.store.lookup import ACCESS_CLASS, scan_locations
from fryer.store.objects import DATA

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


def test_the_size_of_raw_and_of_a_table_is_what_is_kept_on_disk(
    tmp_path: Path,
) -> None:
    store = DiskStore(location=tmp_path)
    source = tmp_path / "source.csv"
    source.write_bytes(b"id,price\na,1\n")
    raw = store.put_raw(source=source)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})

    assert store.size(content=raw) == len(b"id,price\na,1\n")
    data = tmp_path / ACCESS_CLASS / "objects" / sales / DATA
    assert store.size(content=sales) == data.stat().st_size


def test_the_size_of_what_the_store_does_not_hold_is_refused(tmp_path: Path) -> None:
    with pytest.raises(StoreError) as raised:
        DiskStore(location=tmp_path).size(content=ContentHash("a" * 64))

    assert "no object" in str(raised.value)


def test_sweeping_clears_tmp_and_keeps_what_is_stored(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})
    leftover = tmp_path / ACCESS_CLASS / "tmp" / "tmpkilled"
    leftover.write_bytes(b"half")

    store.sweep()

    assert not leftover.parent.exists()
    assert store.size(content=sales) > 0


def test_a_snapshot_holds_every_asset_as_of_its_run(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)
    source = tmp_path / "source.csv"
    source.write_bytes(b"id,price\na,1\n")
    raw = KeyRef(asset="raw.example.sales", key="2024")
    first = {raw: store.put_raw(source=source)}
    second = {SALES: store.put_table(table=TABLE, primary_key=["id"], digits={})}
    later = RunId("20261012T020000Z-9c1d")
    store.publish(run=FIRST, pointers=first)
    store.publish(run=later, pointers=second)

    assert store.snapshot(at=FIRST) == first
    assert store.snapshot(at=None) == {**first, **second}
    assert store.published(run=later)
    assert not store.published(run=RunId("20261013T020000Z-0000"))


def test_nothing_published_is_an_empty_snapshot(tmp_path: Path) -> None:
    assert DiskStore(location=tmp_path).snapshot(at=None) == {}


def test_the_store_says_what_it_holds(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})

    assert store.holds(content=sales)
    assert not store.holds(content=ContentHash("a" * 64))


def test_an_object_is_read_before_it_is_published(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})

    assert_frame_equal(store.scan_object(content=sales), TABLE.sort("id"))
    assert store.resolve(asset=SALES.asset) == {}


def test_a_rollback_to_an_object_gone_since_is_refused_before_anything_is_written(
    tmp_path: Path,
) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})
    store.publish(run=FIRST, pointers={SALES: sales})
    objects = tmp_path / ACCESS_CLASS / "objects"
    for folder in (objects, objects / sales):
        folder.chmod(0o700)
    (objects / sales).rename(tmp_path / "gone")
    rollback = RunId("20261012T020000Z-9c1d")

    with pytest.raises(StoreError) as raised:
        store.roll_back(run=rollback, to=FIRST)

    assert "cannot publish objects the store does not hold" in str(raised.value)
    assert not store.published(run=rollback)


def test_a_run_that_has_published_cannot_roll_back(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)
    sales = store.put_table(table=TABLE, primary_key=["id"], digits={})
    store.publish(run=FIRST, pointers={SALES: sales})

    with pytest.raises(StoreError) as raised:
        store.roll_back(run=FIRST, to=FIRST)

    assert f"run {FIRST} has already published" in str(raised.value)
