from typing import TYPE_CHECKING

from fryer.core.data_id import inputs_hash
from fryer.core.declaration import AssetName
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, RunId
from fryer.run.status import newest_run, published_snapshots
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import Key
    from fryer.store.exported import Exported


class AssetNode(FrozenModel):
    asset: AssetName
    # The hash of its key hashes, so it changes when any key's content does
    content_hash: str
    keys: int


class Edge(FrozenModel):
    # The asset read from, and the one built from it
    source: AssetName
    target: AssetName


class DataGraph(FrozenModel):
    # The run whose snapshot readers see; None before any run published
    run: RunId | None
    nodes: tuple[AssetNode, ...]
    edges: tuple[Edge, ...]


def data_graph(*, exported: Exported) -> DataGraph:
    # As readers see it: the newest published snapshot, with each edge taken
    # from the inputs its keys were built from, not from the declarations,
    # which may since have changed
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    run = newest_run(snapshots=snapshots)
    if run is None:
        return DataGraph(run=None, nodes=(), edges=())
    seen = snapshots[run]
    return DataGraph(
        run=run,
        nodes=tuple(
            AssetNode(
                asset=asset,
                content_hash=asset_hash(asset=asset, keys=keys),
                keys=len(keys),
            )
            for asset, keys in sorted(seen.items())
        ),
        edges=_edges(exported=exported, seen=seen),
    )


def asset_hash(*, asset: AssetName, keys: Mapping[Key, ContentHash]) -> str:
    # Worked out as an asset reading every key of this one alone records its
    # inputs, so the two hashes can be compared
    return inputs_hash(inputs={asset: keys})


def _edges(
    *, exported: Exported, seen: Mapping[AssetName, Mapping[Key, ContentHash]]
) -> tuple[Edge, ...]:
    published = {
        KeyRef(asset=asset, key=key): content
        for asset, keys in seen.items()
        for key, content in keys.items()
    }
    # A published key may have been built more than once to the same content,
    # as an alias is, so each of its data ids counts
    built = {
        version.data_id: version.asset
        for version in exported.versions
        if published.get(KeyRef(asset=version.asset, key=version.key))
        == version.content_hash
    }
    found = {
        Edge(source=each.input_asset, target=built[each.data_id])
        for each in exported.inputs
        if each.data_id in built
    }
    return tuple(sorted(found, key=lambda edge: (edge.source, edge.target)))
