from typing import TYPE_CHECKING, BinaryIO

from fryer.store.interface import StoreError, raw_has_no_table
from fryer.store.joined import joined
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.manifests import Manifests
from fryer.store.objects import ObjectStore
from fryer.store.raw import RawStore

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import AssetName, Key
    from fryer.core.ids import ContentHash, RunId
    from fryer.store.interface import KeyRef


class DiskStore:
    # The Store on disk: the open tree of one location, laid out as fryer.read
    # looks it up, with raw, objects and manifests side by side under it

    def __init__(self, *, location: Path) -> None:
        root = location / ACCESS_CLASS
        self._raw = RawStore(root=root)
        self._objects = ObjectStore(root=root)
        self._manifests = Manifests(root=root)

    def put_raw(self, *, source: Path) -> ContentHash:
        return self._raw.put(source=source)

    def open_raw(self, *, content: ContentHash) -> BinaryIO:
        return self._raw.open(content=content)

    def put_table(
        self,
        *,
        table: pl.LazyFrame,
        primary_key: Sequence[str],
        digits: Mapping[str, int],
    ) -> ContentHash:
        return self._objects.put(table=table, primary_key=primary_key, digits=digits)

    def publish(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None:
        self._refuse_unpublishable(run=run, pointers=pointers)
        self._manifests.publish(run=run, pointers=pointers)

    def roll_back(self, *, run: RunId, to: RunId) -> None:
        # Readers see the snapshot an earlier run published, as of this run
        self._refuse_unpublishable(run=run, pointers=self.snapshot(at=to))
        self._manifests.roll_back(run=run, to=to)

    def _refuse_unpublishable(
        self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]
    ) -> None:
        if self._manifests.published(run=run):
            msg = f"run {run} has already published"
            raise StoreError(msg)
        # Checked before anything is written, so a snapshot can never name an
        # object that is not there for its readers
        unknown = [str(c) for c in pointers.values() if not self.holds(content=c)]
        if unknown:
            msg = (
                f"cannot publish objects the store does not hold: {', '.join(unknown)}"
            )
            raise StoreError(msg)

    def resolve(
        self, *, asset: AssetName, at: RunId | None = None
    ) -> Mapping[Key, ContentHash]:
        return self._manifests.resolve(asset=asset, at=at)

    def snapshot(self, *, at: RunId | None) -> Mapping[KeyRef, ContentHash]:
        # Every key of every asset, as the ledger records a snapshot's entries
        return self._manifests.snapshot(at=at)

    def published(self, *, run: RunId) -> bool:
        return self._manifests.published(run=run)

    def is_current(self, *, run: RunId) -> bool:
        # Whether current names the run's manifest, so readers see its snapshot
        return self._manifests.is_current(run=run)

    def discard(self, *, run: RunId) -> None:
        # Only the run that holds the single-writer lock may: a publish may be
        # between its link and its swap
        self._manifests.discard(run=run)

    def runs(self) -> tuple[RunId, ...]:
        # Each run whose manifest is kept, as fryer.run.retention judges them
        return self._manifests.runs()

    def contents(self) -> tuple[ContentHash, ...]:
        # Each built object kept, not raw, which is kept for ever
        return self._objects.contents()

    def remove(self, *, content: ContentHash) -> None:
        # A built object no snapshot kept points at. Only the run that holds
        # the single-writer lock may: a run may be taking it up again
        self._objects.remove(content=content)

    def scan(self, *, asset: AssetName, at: RunId | None = None) -> pl.LazyFrame:
        keys = self.resolve(asset=asset, at=at)
        if not keys:
            msg = f"{asset} has no published keys"
            raise StoreError(msg)
        # Only what raw holds is refused as raw: an object gone since it was
        # published is reported missing by the object store, not taken for raw
        if any(self._raw.holds(content=c) for c in keys.values()):
            raise raw_has_no_table(asset=asset)
        scans = {key: self._objects.scan(content=c) for key, c in keys.items()}
        return joined(asset=asset, scans=scans)

    def scan_object(self, *, content: ContentHash) -> pl.LazyFrame:
        # One object, published or not, as a run judges it before publishing
        return self._objects.scan(content=content)

    def size(self, *, content: ContentHash) -> int:
        # The bytes kept for it on disk, raw or built, as the ledger records them
        if self._raw.holds(content=content):
            return self._raw.size(content=content)
        return self._objects.size(content=content)

    def sweep(self) -> None:
        # What a write killed part way left in tmp/. Only the run that holds the
        # single-writer lock may call this: any other write may be in progress
        self._raw.sweep()

    def holds(self, *, content: ContentHash) -> bool:
        return self._raw.holds(content=content) or self._objects.holds(content=content)
