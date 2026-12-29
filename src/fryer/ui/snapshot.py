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
    # tree by content, and, of each of its keys, the keys of each asset it
    # was built from
    asset: AssetName
    keys: Mapping[Key, ContentHash]
    frame: pl.LazyFrame
    built_from: Mapping[Key, Mapping[AssetName, tuple[Key, ...]]]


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
        built_from=_built_from(exported=exported, asset=asset, keys=keys),
    )


def read_of(*, published: Published) -> dict[AssetName, tuple[Key, ...]]:
    # The keys of each asset any of its keys was built from
    read: dict[AssetName, set[Key]] = {}
    for inputs in published.built_from.values():
        for asset, keys in inputs.items():
            read.setdefault(asset, set()).update(keys)
    return {each: tuple(sorted(read[each])) for each in sorted(read)}


def _built_from(
    *, exported: Exported, asset: AssetName, keys: Mapping[Key, ContentHash]
) -> dict[Key, dict[AssetName, tuple[Key, ...]]]:
    # By the ledger's versions of the content readers see, as the data graph
    # draws its edges: what each was built from, which the declarations,
    # changed since, may not say. A key whose version readers see is an
    # older one, as when a check holds the newest, was built from what that
    # one read
    built = {
        version.data_id: version.key
        for version in exported.versions
        if version.asset == asset and keys.get(version.key) == version.content_hash
    }
    read: dict[Key, dict[AssetName, set[Key]]] = {}
    for row in exported.inputs:
        if row.data_id in built:
            inputs = read.setdefault(built[row.data_id], {})
            inputs.setdefault(row.input_asset, set()).add(row.input_key)
    return {
        key: {each: tuple(sorted(inputs[each])) for each in sorted(inputs)}
        for key, inputs in sorted(read.items())
    }
