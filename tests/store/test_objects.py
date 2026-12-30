from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.core.ids import ContentHash
from fryer.store import objects
from fryer.store.content_hash import parquet_hash
from fryer.store.files import READ_ONLY, READ_ONLY_FOLDER
from fryer.store.interface import StoreError
from fryer.store.memory import MemoryStore
from fryer.store.objects import DATA, ObjectStore
from tests.store.files import names

if TYPE_CHECKING:
    from pathlib import Path

SCHEMA = {"id": pl.String, "price": pl.Int64, "rate": pl.Float64}
DIGITS = {"rate": 6}


def _table(*rows: tuple[str, int, float]) -> pl.LazyFrame:
    return pl.LazyFrame(rows, schema=SCHEMA, orient="row")


SALES = _table(("b", 2, 0.5), ("a", 1, 0.25), ("c", 3, 0.125))
SHUFFLED = _table(("c", 3, 0.125), ("b", 2, 0.5), ("a", 1, 0.25))


def _put(*, store: ObjectStore, table: pl.LazyFrame) -> ContentHash:
    return store.put(table=table, primary_key=["id"], digits=DIGITS)


def _refusal(*, store: ObjectStore, table: pl.LazyFrame, primary_key: list[str]) -> str:
    with pytest.raises(StoreError) as raised:
        store.put(table=table, primary_key=primary_key, digits={})
    return str(raised.value)


def test_a_table_is_named_by_its_content_hash_and_reads_back_sorted(
    tmp_path: Path,
) -> None:
    store = ObjectStore(root=tmp_path / "open")

    content = _put(store=store, table=SALES)

    path = tmp_path / "open" / "objects" / content / DATA
    assert content == parquet_hash(path=path, digits=DIGITS)
    assert_frame_equal(store.scan(content=content), SALES.sort("id"))


def test_a_key_written_twice_is_one_object_written_once(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")
    first = _put(store=store, table=SALES)
    written = (tmp_path / "open" / "objects" / first / DATA).stat()

    second = _put(store=store, table=SHUFFLED)

    assert first == second
    assert names(directory=tmp_path / "open" / "objects") == [first]
    assert (tmp_path / "open" / "objects" / first / DATA).stat().st_ino == (
        written.st_ino
    )
    assert names(directory=tmp_path / "open" / "tmp") == []


def test_the_same_rows_in_any_order_are_written_as_the_same_bytes(
    tmp_path: Path,
) -> None:
    first = _put(store=ObjectStore(root=tmp_path / "one"), table=SALES)
    second = _put(store=ObjectStore(root=tmp_path / "two"), table=SHUFFLED)

    def data(*, root: str) -> bytes:
        return (tmp_path / root / "objects" / first / DATA).read_bytes()

    assert first == second
    assert data(root="one") == data(root="two")


def test_a_large_table_in_any_order_is_written_as_the_same_bytes(
    tmp_path: Path,
) -> None:
    # Large enough that the streaming writer works in many batches, which left
    # to itself it cuts into row groups differently on each run
    rows = 1_000_000
    ids = pl.int_range(rows, eager=True)
    table = pl.LazyFrame({"id": ids.cast(pl.String), "price": ids})
    orders = [
        table,
        *(
            table.collect().sample(fraction=1, shuffle=True, seed=seed).lazy()
            for seed in (1, 2)
        ),
    ]

    written = set()
    for number, order in enumerate(orders):
        root = tmp_path / str(number)
        content = ObjectStore(root=root).put(table=order, primary_key=["id"], digits={})
        written.add((root / "objects" / content / DATA).read_bytes())

    assert len(written) == 1


# Keyed by area, then day, with nulls and repeats in both, a float among the
# other columns, and two rows alike in every column
RANGED = pl.LazyFrame(
    {
        "area": ["b", None, "a", "b", "a", None, "c", "a", "b", "a"],
        "day": [2, 1, None, 1, 2, 2, 1, 1, None, 1],
        "rate": [0.5, 0.25, float("nan"), 0.125, -0.0, 0.0, 1.5, 2.5, 0.75, 2.5],
    }
)


# Row groups of four rows, so that for each size of range below a row group
# spans two ranges
SMALL_ROW_GROUPS = 4


def _written(*, root: Path, table: pl.LazyFrame, primary_key: list[str]) -> bytes:
    content = ObjectStore(root=root).put(
        table=table, primary_key=primary_key, digits=DIGITS
    )
    return (root / "objects" / content / DATA).read_bytes()


def _sorted_once(*, path: Path, table: pl.LazyFrame, primary_key: list[str]) -> bytes:
    # As the store wrote every table before it sorted a large one in ranges:
    # one sort, by the key then the other columns, in its row groups
    names = table.collect_schema().names()
    order = [*primary_key, *(name for name in names if name not in primary_key)]
    table.sort(order).sink_parquet(
        path, compression="zstd", row_group_size=objects.ROW_GROUP_SIZE
    )
    return path.read_bytes()


@pytest.mark.parametrize("most", [1, 2, 3, 4])
def test_a_table_sorted_a_range_at_a_time_is_written_as_one_sort_writes_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, most: int
) -> None:
    monkeypatch.setattr(objects, "ROW_GROUP_SIZE", SMALL_ROW_GROUPS)
    monkeypatch.setattr(objects, "SORTED_AT_ONCE", most)

    ranged = _written(root=tmp_path / "ranged", table=RANGED, primary_key=["area"])

    assert ranged == _sorted_once(
        path=tmp_path / "once.parquet", table=RANGED, primary_key=["area"]
    )


def test_rows_alike_in_every_column_are_sorted_as_one_range(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    alike = pl.LazyFrame({"id": ["a", "a", "a", "b"], "rate": [0.5, 0.5, 0.5, 0.25]})
    monkeypatch.setattr(objects, "ROW_GROUP_SIZE", 2)
    monkeypatch.setattr(objects, "SORTED_AT_ONCE", 1)

    ranged = _written(root=tmp_path / "ranged", table=alike, primary_key=["id"])

    assert ranged == _sorted_once(
        path=tmp_path / "once.parquet", table=alike, primary_key=["id"]
    )


def test_a_table_with_no_rows_is_written(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    content = _put(store=store, table=_table())

    assert store.scan(content=content).collect().schema == pl.Schema(SCHEMA)
    assert store.scan(content=content).collect().height == 0


def test_rows_tied_on_the_key_are_sorted_by_the_other_columns(
    tmp_path: Path,
) -> None:
    store = ObjectStore(root=tmp_path / "open")
    tied = _table(("a", 2, 0.5), ("a", 1, 0.25))

    content = _put(store=store, table=tied)

    assert store.scan(content=content).collect()["price"].to_list() == [1, 2]


def test_the_disk_and_memory_stores_agree_on_the_hash(tmp_path: Path) -> None:
    on_disk = _put(store=ObjectStore(root=tmp_path / "open"), table=SALES)

    in_memory = MemoryStore().put_table(table=SALES, primary_key=["id"], digits=DIGITS)

    assert on_disk == in_memory


def test_different_rows_are_different_objects(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    first = _put(store=store, table=_table(("a", 1, 0.25)))
    second = _put(store=store, table=_table(("a", 2, 0.25)))

    assert first != second
    assert names(directory=tmp_path / "open" / "objects") == sorted([first, second])


def test_an_object_cannot_be_written_to(tmp_path: Path) -> None:
    content = _put(store=ObjectStore(root=tmp_path / "open"), table=SALES)

    folder = tmp_path / "open" / "objects" / content
    assert folder.stat().st_mode & 0o777 == READ_ONLY_FOLDER
    assert (folder / DATA).stat().st_mode & 0o777 == READ_ONLY


def test_an_object_left_writable_by_a_killed_write_is_made_read_only(
    tmp_path: Path,
) -> None:
    store = ObjectStore(root=tmp_path / "open")
    content = _put(store=store, table=SALES)
    folder = tmp_path / "open" / "objects" / content
    # As a write killed between moving the folder in and closing it leaves it
    folder.chmod(0o700)

    _put(store=store, table=SALES)

    assert folder.stat().st_mode & 0o777 == READ_ONLY_FOLDER


def test_a_root_duckdb_would_read_as_a_pattern_is_refused(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open [1]")

    problem = _refusal(store=store, table=SALES, primary_key=["id"])

    assert "its name holds one of *?[{" in problem
    assert names(directory=tmp_path / "open [1]" / "tmp") == []


def test_an_unknown_object_is_refused(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.scan(content=ContentHash("0" * 64))

    assert "no object" in str(raised.value)


def test_it_holds_only_what_it_stored(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    kept = _put(store=store, table=SALES)

    assert store.holds(content=kept)
    assert not store.holds(content=ContentHash("0" * 64))


def test_holding_refuses_a_name_that_is_not_a_sha256(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.holds(content=ContentHash("../" + "0" * 61))

    assert "is not a SHA-256 in lower-case hex" in str(raised.value)


def test_a_name_that_is_not_a_sha256_is_refused(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.scan(content=ContentHash("../" + "0" * 61))

    assert "is not a SHA-256 in lower-case hex" in str(raised.value)


def test_a_primary_key_the_table_lacks_is_refused(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    problem = _refusal(store=store, table=SALES, primary_key=["id", "day"])

    assert "the primary key names columns the table does not have: ['day']" in problem
    assert names(directory=tmp_path / "open" / "tmp") == []


def test_a_table_that_cannot_be_hashed_leaves_no_trace(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")
    narrow = pl.LazyFrame({"id": ["a"], "n": pl.Series([1], dtype=pl.Int32)})

    problem = _refusal(store=store, table=narrow, primary_key=["id"])

    assert "cannot be hashed: n is Int32" in problem
    assert names(directory=tmp_path / "open" / "objects") == []
    assert names(directory=tmp_path / "open" / "tmp") == []


def test_each_object_is_listed_and_nothing_else(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")
    assert store.contents() == ()
    content = _put(store=store, table=SALES)
    # Not a hash, so nothing retention may take for an object
    (tmp_path / "open" / "objects" / "notes").mkdir()

    assert store.contents() == (content,)


def test_a_removed_object_is_gone_whole_and_leaves_nothing_behind(
    tmp_path: Path,
) -> None:
    store = ObjectStore(root=tmp_path / "open")
    content = _put(store=store, table=SALES)
    other = _put(store=store, table=_table(("d", 4, 1.0)))

    store.remove(content=content)

    assert not store.holds(content=content)
    assert store.contents() == (other,)
    assert names(directory=tmp_path / "open" / "tmp") == []


def test_removing_a_name_that_is_not_a_hash_is_refused(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.remove(content=ContentHash("../raw"))

    assert "is not a SHA-256" in str(raised.value)
