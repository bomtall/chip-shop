from typing import TYPE_CHECKING

import polars as pl

from fryer.store.interface import StoreError
from fryer.store.manifests import Manifests
from fryer.store.objects import ObjectStore

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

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
    # Sorted by key, so the same keys are always the same frame
    scans = {
        key: ObjectStore(root=found[key][0]).scan(content=found[key][1])
        for key in sorted(found)
    }
    _refuse_mixed_schemas(asset=asset, scans=scans)
    return pl.concat(scans.values())


def _refuse_mixed_schemas(
    *, asset: AssetName, scans: Mapping[Key, pl.LazyFrame]
) -> None:
    # Keys can come from different locations, built by different code, so they
    # are compared now, from each file's footer, rather than fail when the
    # frame is collected with an error that names neither the asset nor a key
    schemas = {key: scan.collect_schema() for key, scan in scans.items()}
    first, *rest = schemas
    differing = [key for key in rest if schemas[key] != schemas[first]]
    if differing:
        listed = "\n".join(
            f"  {key}: {dict(schemas[key])}" for key in [first, *differing]
        )
        msg = f"the keys of {asset} do not share one schema:\n{listed}"
        raise StoreError(msg)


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
