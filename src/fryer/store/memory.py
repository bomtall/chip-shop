import hashlib
import io
import tempfile
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from fryer.core.ids import ContentHash, RunId
from fryer.store.content_hash import ContentHashError, parquet_hash
from fryer.store.files import run_name
from fryer.store.geoparquet import geo_metadata
from fryer.store.interface import KeyRef, StoreError, raw_has_no_table
from fryer.store.joined import joined
from fryer.store.objects import refuse_missing_key

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    import polars as pl

    from fryer.core.declaration import AssetName, Key


class MemoryStore:
    # A Store held in memory, for tests of everything that sits above the store

    def __init__(self) -> None:
        self._raw: dict[ContentHash, bytes] = {}
        self._tables: dict[ContentHash, pl.DataFrame] = {}
        self._snapshots: dict[RunId, dict[KeyRef, ContentHash]] = {}

    def put_raw(self, *, source: Path) -> ContentHash:
        data = source.read_bytes()
        content = ContentHash(hashlib.sha256(data).hexdigest())
        self._raw.setdefault(content, data)
        return content

    def open_raw(self, *, content: ContentHash) -> AbstractContextManager[BinaryIO]:
        if content not in self._raw:
            msg = f"no raw object {content}"
            raise StoreError(msg)
        return nullcontext(io.BytesIO(self._raw[content]))

    def put_table(
        self,
        *,
        table: pl.LazyFrame,
        primary_key: Sequence[str],
        digits: Mapping[str, int],
    ) -> ContentHash:
        refuse_missing_key(
            primary_key=primary_key, names=table.collect_schema().names()
        )
        frame = table.collect().sort(primary_key)
        # Hashed as the real store will hash it, from the Parquet polars writes
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "table.parquet"
            frame.write_parquet(path, metadata=geo_metadata(schema=frame.schema))
            try:
                content = parquet_hash(path=path, digits=digits)
            except ContentHashError as error:
                raise StoreError(str(error)) from error
        self._tables.setdefault(content, frame)
        return content

    def publish(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None:
        # Refused as the store on disk refuses it, which names a file by the run
        run_name(run=run)
        if run in self._snapshots:
            msg = f"run {run} has already published"
            raise StoreError(msg)
        unknown = [str(c) for c in pointers.values() if not self._holds(content=c)]
        if unknown:
            msg = (
                f"cannot publish objects the store does not hold: {', '.join(unknown)}"
            )
            raise StoreError(msg)
        self._snapshots[run] = {**self._snapshot(at=None), **pointers}

    def resolve(
        self, *, asset: AssetName, at: RunId | None = None
    ) -> Mapping[Key, ContentHash]:
        snapshot = self._snapshot(at=at)
        return {
            ref.key: content for ref, content in snapshot.items() if ref.asset == asset
        }

    def scan(self, *, asset: AssetName, at: RunId | None = None) -> pl.LazyFrame:
        keys = self.resolve(asset=asset, at=at)
        if not keys:
            msg = f"{asset} has no published keys"
            raise StoreError(msg)
        if any(content not in self._tables for content in keys.values()):
            raise raw_has_no_table(asset=asset)
        scans = {key: self._tables[c].lazy() for key, c in keys.items()}
        return joined(asset=asset, scans=scans)

    def _holds(self, *, content: ContentHash) -> bool:
        return content in self._raw or content in self._tables

    def _snapshot(self, *, at: RunId | None) -> dict[KeyRef, ContentHash]:
        if at is None:
            return next(reversed(self._snapshots.values()), {})
        if at not in self._snapshots:
            msg = f"run {at} published no snapshot"
            raise StoreError(msg)
        return self._snapshots[at]
