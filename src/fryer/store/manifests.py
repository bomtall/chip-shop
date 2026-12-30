import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import ValidationError

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, Digest, RunId
from fryer.store.files import (
    READ_ONLY,
    is_current,
    is_run_name,
    linked,
    point,
    run_name,
    sync,
)
from fryer.store.interface import KeyRef, StoreError

if TYPE_CHECKING:
    from collections.abc import Mapping

MANIFESTS = "manifests"
CURRENT = "current"
SUFFIX = ".json"


class Manifest(FrozenModel):
    # One run's snapshot: every published key of every asset, not only the keys
    # the run itself built, so reading as of a run reads one file
    run: RunId
    pointers: dict[AssetName, dict[Key, Digest]]


class Manifests:
    # The snapshots of one access class: manifests/<run>.json for each run that
    # published, never changed once written, and current, a link to the newest,
    # swapped in one step, so a reader sees all of one snapshot or all of the next

    def __init__(self, *, root: Path) -> None:
        self._manifests = root / MANIFESTS
        self._current = root / CURRENT
        self._tmp = root / "tmp"

    def publish(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None:
        snapshot = {**_pointers(manifest=self._read(at=None)), **pointers}
        self._write(run=run, snapshot=snapshot)

    def roll_back(self, *, run: RunId, to: RunId) -> None:
        # The earlier run's snapshot whole, as the run's own, so readers see
        # all of it in one swap, keys published since it gone with the rest
        self._write(run=run, snapshot=self.snapshot(at=to))

    def _write(self, *, run: RunId, snapshot: Mapping[KeyRef, ContentHash]) -> None:
        name = _file_name(run=run)
        target = self._manifests / name
        # What current holds: relative, so the tree still reads once restored
        pointed = Path(MANIFESTS) / name
        self._manifests.mkdir(parents=True, exist_ok=True)
        self._tmp.mkdir(parents=True, exist_ok=True)
        handle, temporary_name = tempfile.mkstemp(dir=self._tmp)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(handle, "wb") as writing:
                writing.write(_written(run=run, snapshot=snapshot))
                writing.flush()
                # On disk before it has a name, so current never names lost bytes
                os.fsync(writing.fileno())
            temporary.chmod(READ_ONLY)
            _link(temporary=temporary, target=target, run=run)
            try:
                sync(directory=self._manifests)
                point(current=self._current, target=pointed, tmp=self._tmp)
            except BaseException:
                # A publish that raises publishes nothing, as of its own run
                # too, so the run can try again; unless current names it
                # already, as it does when only the last sync failed
                if not is_current(current=self._current, target=pointed):
                    target.unlink()
                raise
        finally:
            temporary.unlink(missing_ok=True)

    def published(self, *, run: RunId) -> bool:
        return linked(path=self._manifests / _file_name(run=run))

    def is_current(self, *, run: RunId) -> bool:
        return is_current(
            current=self._current, target=Path(MANIFESTS) / _file_name(run=run)
        )

    def runs(self) -> tuple[RunId, ...]:
        # Every run a manifest is kept for, whether current ever named it or
        # not; a name no run could have is no manifest, so is left alone
        if not self._manifests.is_dir():
            return ()
        named = (path.name for path in self._manifests.iterdir())
        return tuple(
            sorted(
                RunId(name.removesuffix(SUFFIX))
                for name in named
                if name.endswith(SUFFIX) and is_run_name(name=name.removesuffix(SUFFIX))
            )
        )

    def discard(self, *, run: RunId) -> None:
        # A manifest readers of current do not see: one current never named,
        # which a publish killed between its link and its swap leaves, so one
        # reading as of its run must not see a snapshot never published; or
        # one retention no longer keeps. Never the one current names
        if self.is_current(run=run):
            msg = f"run {run} is the snapshot readers see, so cannot be discarded"
            raise StoreError(msg)
        path = self._manifests / _file_name(run=run)
        if linked(path=path):
            path.unlink()
            # Gone from disk too, so a power cut cannot bring it back
            sync(directory=self._manifests)

    def resolve(
        self, *, asset: AssetName, at: RunId | None
    ) -> Mapping[Key, ContentHash]:
        manifest = self._read(at=at)
        if manifest is None:
            return {}
        keys = manifest.pointers.get(asset, {})
        return {key: ContentHash(content) for key, content in keys.items()}

    def snapshot(self, *, at: RunId | None) -> Mapping[KeyRef, ContentHash]:
        return _pointers(manifest=self._read(at=at))

    def _read(self, *, at: RunId | None) -> Manifest | None:
        path = self._current if at is None else self._manifests / _file_name(run=at)
        try:
            # Opened through current, which follows the link once, so a swap
            # during the read changes nothing already opened
            data = path.read_bytes()
        except FileNotFoundError as error:
            if at is not None:
                msg = f"run {at} published no snapshot"
                raise StoreError(msg) from error
            if linked(path=path):
                msg = f"{CURRENT} points at a manifest that is not there: {error}"
                raise StoreError(msg) from error
            # Nothing published yet: once there, current is only ever replaced
            return None
        try:
            return Manifest.model_validate_json(data)
        except ValidationError as error:
            msg = f"{path} is not a manifest: {error}"
            raise StoreError(msg) from error


def _file_name(*, run: RunId) -> str:
    return f"{run_name(run=run)}{SUFFIX}"


def _link(*, temporary: Path, target: Path, run: RunId) -> None:
    # A link never replaces a file, so a manifest, once there, is never written
    # to again, and a run publishes once
    try:
        target.hardlink_to(temporary)
    except FileExistsError as error:
        msg = f"run {run} has already published"
        raise StoreError(msg) from error


def _pointers(*, manifest: Manifest | None) -> dict[KeyRef, ContentHash]:
    if manifest is None:
        return {}
    return {
        KeyRef(asset=asset, key=key): ContentHash(content)
        for asset, keys in manifest.pointers.items()
        for key, content in keys.items()
    }


def _written(*, run: RunId, snapshot: Mapping[KeyRef, ContentHash]) -> bytes:
    # Sorted, so the same snapshot is always the same bytes
    pointers: dict[str, dict[str, str]] = {}
    for ref in sorted(snapshot, key=lambda ref: (ref.asset, ref.key)):
        pointers.setdefault(ref.asset, {})[ref.key] = snapshot[ref]
    manifest = Manifest(run=run, pointers=pointers)
    return (manifest.model_dump_json(indent=2) + "\n").encode()
