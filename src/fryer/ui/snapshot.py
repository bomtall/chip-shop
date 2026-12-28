from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.run.status import newest_run, published_snapshots
from fryer.store.joined import joined
from fryer.store.objects import ObjectStore

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import AssetName, Key
    from fryer.core.ids import ContentHash
    from fryer.store.exported import Exported
    from fryer.store.ledger_export import RunRow


@dataclass(frozen=True, kw_only=True)
class Snapshot:
    # The newest snapshot the ledger export records, which readers see: the
    # run that published it and the content of every key it holds
    run: RunRow
    keys: Mapping[AssetName, Mapping[Key, ContentHash]]


@dataclass(frozen=True, kw_only=True)
class Published:
    # An asset as the snapshot holds it, every key as one frame read from the
    # tree by content, and the keys of each asset its keys were built from
    asset: AssetName
    keys: Mapping[Key, ContentHash]
    frame: pl.LazyFrame
    read: Mapping[AssetName, tuple[Key, ...]]


def newest_snapshot(*, exported: Exported) -> Snapshot | None:
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    newest = newest_run(snapshots=snapshots)
    if newest is None:
        return None
    [run] = [each for each in exported.runs if each.run == newest]
    return Snapshot(run=run, keys=snapshots[newest])


def published(
    *, root: Path, exported: Exported, snapshot: Snapshot, asset: AssetName
) -> Published | None:
    # None when the snapshot holds no key of the asset. A page reads only
    # what readers see, never a table it is not shown, as the browser gets
    # only what the page works out from it
    keys = snapshot.keys.get(asset)
    if keys is None:
        return None
    objects = ObjectStore(root=root)
    return Published(
        asset=asset,
        keys=keys,
        frame=joined(
            asset=asset,
            scans={key: objects.scan(content=content) for key, content in keys.items()},
        ),
        read=_read(exported=exported, asset=asset, keys=keys),
    )


def _read(
    *, exported: Exported, asset: AssetName, keys: Mapping[Key, ContentHash]
) -> dict[AssetName, tuple[Key, ...]]:
    # By the ledger's versions of the content readers see, as the data graph
    # draws its edges: what each was built from, which the declarations,
    # changed since, may not say
    built = {
        version.data_id
        for version in exported.versions
        if version.asset == asset and keys.get(version.key) == version.content_hash
    }
    read: dict[AssetName, set[Key]] = {}
    for row in exported.inputs:
        if row.data_id in built:
            read.setdefault(row.input_asset, set()).add(row.input_key)
    return {each: tuple(sorted(read[each])) for each in sorted(read)}
