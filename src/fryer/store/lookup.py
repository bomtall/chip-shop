from typing import TYPE_CHECKING

from fryer.store.interface import StoreError, raw_has_no_table
from fryer.store.joined import joined
from fryer.store.manifests import Manifests
from fryer.store.objects import ObjectStore
from fryer.store.raw import RawStore

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import AssetName, Key
    from fryer.core.ids import ContentHash, RunId

# The only access class for now; each location holds one tree per class
ACCESS_CLASS = "open"


def scan_locations(
    *, locations: Sequence[Path], asset: AssetName, at: RunId | None
) -> pl.LazyFrame:
    # The locations in lookup order: the write location, then each read location
    trees = [location / ACCESS_CLASS for location in locations]
    found = (
        _current(trees=trees, asset=asset)
        if at is None
        else _as_of(trees=trees, asset=asset, at=at)
    )
    if not found:
        msg = f"{asset} is published in none of the {len(trees)} locations"
        raise StoreError(msg)
    # As DiskStore.scan refuses it: only what raw holds is raw, so an object
    # gone since it was published is still reported missing
    if any(RawStore(root=tree).holds(content=c) for tree, c in found.values()):
        raise raw_has_no_table(asset=asset)
    scans = {
        key: ObjectStore(root=tree).scan(content=content)
        for key, (tree, content) in found.items()
    }
    return joined(asset=asset, scans=scans)


def _current(
    *, trees: Sequence[Path], asset: AssetName
) -> dict[Key, tuple[Path, ContentHash]]:
    # Key by key, the first location that publishes a key wins, so a key built
    # in the write location shadows the same key everywhere after it, and the
    # keys it has not built still come from the read locations
    found: dict[Key, tuple[Path, ContentHash]] = {}
    for tree in trees:
        keys = Manifests(root=tree).resolve(asset=asset, at=None)
        for key, content in keys.items():
            found.setdefault(key, (tree, content))
    return found


def _as_of(
    *, trees: Sequence[Path], asset: AssetName, at: RunId
) -> dict[Key, tuple[Path, ContentHash]]:
    # Exactly the snapshot that run published, wherever it is, and nothing from
    # any other location, so a pinned read gives the same rows however the
    # other locations change
    for tree in trees:
        manifests = Manifests(root=tree)
        if manifests.published(run=at):
            keys = manifests.resolve(asset=asset, at=at)
            if not keys:
                msg = f"run {at} published a snapshot without {asset}"
                raise StoreError(msg)
            return {key: (tree, content) for key, content in keys.items()}
    msg = f"run {at} published no snapshot in any of the {len(trees)} locations"
    raise StoreError(msg)
