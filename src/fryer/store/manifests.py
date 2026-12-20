import os
import string
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import ValidationError

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, Digest, RunId
from fryer.store.files import READ_ONLY, sync
from fryer.store.interface import KeyRef, StoreError

if TYPE_CHECKING:
    from collections.abc import Mapping

MANIFESTS = "manifests"
CURRENT = "current"
# A run id names a file, so it may hold nothing that reads as a path, such as
# a slash or a leading dot; ids look like 20261011T020000Z-4f2a
RUN_ID = frozenset(string.ascii_letters + string.digits + "-")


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
        self._root = root
        self._manifests = root / MANIFESTS
        self._current = root / CURRENT
        self._tmp = root / "tmp"

    def publish(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None:
        name = _file_name(run=run)
        target = self._manifests / name
        snapshot = {**_pointers(manifest=self._read(at=None)), **pointers}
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
                self._point(name=name)
            except BaseException:
                # A publish that raises publishes nothing, as of its own run
                # too, so the run can try again; unless current names it
                # already, as it does when only the last sync failed
                if not self._is_current(name=name):
                    target.unlink()
                raise
        finally:
            temporary.unlink(missing_ok=True)

    def resolve(
        self, *, asset: AssetName, at: RunId | None
    ) -> Mapping[Key, ContentHash]:
        manifest = self._read(at=at)
        if manifest is None:
            return {}
        keys = manifest.pointers.get(asset, {})
        return {key: ContentHash(content) for key, content in keys.items()}

    def _point(self, *, name: str) -> None:
        # Made beside the store and renamed over current: a rename replaces a
        # name in one step, so there is no moment with no current, or half of one.
        # Relative, so the tree still reads once restored somewhere else
        link = self._tmp / f"{name}.{CURRENT}"
        link.unlink(missing_ok=True)
        try:
            link.symlink_to(Path(MANIFESTS) / name)
            link.replace(self._current)
            sync(directory=self._root)
        finally:
            # Gone once renamed; left only if the rename failed
            link.unlink(missing_ok=True)

    def _is_current(self, *, name: str) -> bool:
        try:
            return self._current.readlink() == Path(MANIFESTS) / name
        except FileNotFoundError:
            return False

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
            if _linked(path=path):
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
    if not run or not set(run) <= RUN_ID:
        msg = f"{run!r} cannot name a manifest: a run id is letters, digits and -"
        raise StoreError(msg)
    return f"{run}.json"


def _link(*, temporary: Path, target: Path, run: RunId) -> None:
    # A link never replaces a file, so a manifest, once there, is never written
    # to again, and a run publishes once
    try:
        target.hardlink_to(temporary)
    except FileExistsError as error:
        msg = f"run {run} has already published"
        raise StoreError(msg) from error


def _linked(*, path: Path) -> bool:
    # Not is_symlink, which takes any error, such as no permission, for no link
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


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
