import shutil
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.ids import ContentHash
from fryer.core.sunk import sunk
from fryer.store.content_hash import ContentHashError, parquet_hash
from fryer.store.files import (
    READ_ONLY,
    READ_ONLY_FOLDER,
    WRITABLE_FOLDER,
    checked,
    is_digest,
    linked,
    sync,
)
from fryer.store.geoparquet import geo_metadata
from fryer.store.interface import StoreError

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# One file for now; an object is a folder so a large one can later be several
DATA = "data.parquet"
# Fixed, since the streaming writer would otherwise cut row groups wherever its
# batches fall, which varies from run to run, and the same rows would be
# written as different bytes
ROW_GROUP_SIZE = 100_000
# The most rows sorted at once. A table is written unsorted first, then sorted
# a range of its rows at a time, each in a query of its own, so a larger one is
# never held whole: sorted at once, the 18.8 million rows of BIS's
# international debt securities took 29.7 GB, and its locational banking
# statistics, twice as many, more than 40 GB. A range is of the values of the
# fewest first columns in sort order whose values each hold no more than this
# many rows, so a range holds up to twice as many
SORTED_AT_ONCE = 2_000_000
UNSORTED = "unsorted.parquet"
# Beside the columns a range is counted by, which no column of a table can be
# named, as each is named by an identifier
COUNT = "range:count"
RANGE = "range:number"


class ObjectStore:
    # The built half of a store on disk, for one access class: each table in
    # objects/<content-hash>/, written first under tmp/, the same tmp/ as raw,
    # on the same file system so a finished object is moved into place in one step

    def __init__(self, *, root: Path) -> None:
        self._objects = root / "objects"
        self._tmp = root / "tmp"

    def put(
        self,
        *,
        table: pl.LazyFrame,
        primary_key: Sequence[str],
        digits: Mapping[str, int],
    ) -> ContentHash:
        self._objects.mkdir(parents=True, exist_ok=True)
        self._tmp.mkdir(parents=True, exist_ok=True)
        folder = Path(tempfile.mkdtemp(dir=self._tmp))
        try:
            path = folder / DATA
            # Apart from the object's folder, so nothing but its data is moved in
            with tempfile.TemporaryDirectory(dir=self._tmp) as sorting:
                _write(
                    table=table, primary_key=primary_key, path=path, work=Path(sorting)
                )
            path.chmod(READ_ONLY)
            # Read back from the file once it is on disk, so the name is the hash
            # of what was written, not of what was meant to be
            content = _hashed(path=path, digits=digits)
            target = self._objects / content
            # The same rows stored again are one object, and an object, once
            # there, is never written to again. Only the run holding the
            # single-writer lock writes, so no other can move one in meanwhile
            if not target.exists():
                sync(directory=folder)
                folder.rename(target)
                sync(directory=self._objects)
            # After the move, since a folder can be moved only while it can be
            # written to, and again for one already there, in case a write was
            # killed between its move and this
            target.chmod(READ_ONLY_FOLDER)
        finally:
            # Moved or not, the temporary folder goes: on an error nothing is
            # left, and once moved it lives on under objects/
            shutil.rmtree(folder, ignore_errors=True)
        return content

    def holds(self, *, content: ContentHash) -> bool:
        return linked(path=self._objects / checked(content=content))

    def contents(self) -> tuple[ContentHash, ...]:
        # Every object kept; a name that is not a hash is no object, so is
        # left alone
        if not self._objects.is_dir():
            return ()
        named = (path.name for path in self._objects.iterdir())
        return tuple(
            sorted(ContentHash(name) for name in named if is_digest(name=name))
        )

    def remove(self, *, content: ContentHash) -> None:
        # Only the run holding the single-writer lock may: a write may be
        # taking up the same object meanwhile
        folder = self._objects / checked(content=content)
        self._tmp.mkdir(parents=True, exist_ok=True)
        holder = Path(tempfile.mkdtemp(dir=self._tmp))
        folder.chmod(WRITABLE_FOLDER)
        # Moved out in one step, so under objects/ it is whole or not there;
        # what a kill leaves in tmp/ the next writer sweeps
        folder.rename(holder / content)
        sync(directory=self._objects)
        shutil.rmtree(holder)

    def size(self, *, content: ContentHash) -> int:
        return sum(path.stat().st_size for path in self.files(content=content))

    def scan(self, *, content: ContentHash) -> pl.LazyFrame:
        return pl.scan_parquet(self.files(content=content), glob=False)

    def files(self, *, content: ContentHash) -> list[Path]:
        # Its Parquet files, for a reader other than polars, as the console's
        # DuckDB is
        folder = self._objects / checked(content=content)
        if not folder.is_dir():
            msg = f"no object {content}"
            raise StoreError(msg)
        return sorted(folder.glob("*.parquet"))


def _write(
    *, table: pl.LazyFrame, primary_key: Sequence[str], path: Path, work: Path
) -> None:
    # Sorted by the key, then by every other column, so the same rows in any
    # order are written as the same bytes, and a reader of a few keys reads
    # only the row groups that hold them
    schema = table.collect_schema()
    names = list(schema)
    refuse_missing_key(primary_key=primary_key, names=names)
    order = [*primary_key, *(name for name in names if name not in primary_key)]
    unsorted = work / UNSORTED
    sunk(frame=table, path=unsorted)
    parts: list[Path] = []
    for number, rows in enumerate(
        _ranges(rows=pl.scan_parquet(unsorted, glob=False), order=order)
    ):
        part = work / f"{number}.parquet"
        sunk(frame=rows.sort(order), path=part)
        parts.append(part)
    # The ranges in order are the rows sorted, read back as one, so the row
    # groups are cut where one sort of them all would cut them. Synced as it
    # closes, so the bytes are on disk before the file is read back. Opened
    # here, as sunk opens its file
    with path.open("wb") as file:
        pl.scan_parquet(parts, glob=False).sink_parquet(
            file,
            compression="zstd",
            row_group_size=ROW_GROUP_SIZE,
            sync_on_close="all",
            metadata=geo_metadata(schema=schema),
        )


def _ranges(*, rows: pl.LazyFrame, order: list[str]) -> list[pl.LazyFrame]:
    # The rows in ranges of the order, each found by the values of its first
    # columns, nulls among them, and cut where the rows before reach each
    # multiple of SORTED_AT_ONCE; all of them in one where there are no more
    if rows.select(pl.len()).collect().item() <= SORTED_AT_ONCE:
        return [rows]
    by = _range_columns(rows=rows, order=order)
    counts = pl.col(COUNT)
    numbered = (
        _counted(rows=rows, by=by)
        .sort(by)
        .with_columns(((counts.cum_sum() - counts) // SORTED_AT_ONCE).alias(RANGE))
        .drop(COUNT)
        .collect()
    )
    return [
        rows.join(values.lazy(), on=by, how="semi", nulls_equal=True)
        for values in numbered.partition_by(
            RANGE, maintain_order=True, include_key=False
        )
    ]


def _range_columns(*, rows: pl.LazyFrame, order: list[str]) -> list[str]:
    # The fewest first columns of the order whose values each hold no more
    # than SORTED_AT_ONCE rows; else every column, as rows alike in all of them
    # cannot be parted
    for depth in range(1, len(order)):
        largest = _counted(rows=rows, by=order[:depth]).select(pl.col(COUNT).max())
        if largest.collect().item() <= SORTED_AT_ONCE:
            return order[:depth]
    return order


def _counted(*, rows: pl.LazyFrame, by: list[str]) -> pl.LazyFrame:
    return rows.group_by(by).agg(pl.len().alias(COUNT))


def refuse_missing_key(*, primary_key: Sequence[str], names: Sequence[str]) -> None:
    missing = [name for name in primary_key if name not in names]
    if missing:
        msg = f"the primary key names columns the table does not have: {missing}"
        raise StoreError(msg)


def _hashed(*, path: Path, digits: Mapping[str, int]) -> ContentHash:
    try:
        return parquet_hash(path=path, digits=digits)
    except ContentHashError as error:
        raise StoreError(str(error)) from error
