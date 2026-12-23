from typing import TYPE_CHECKING

from fryer.core.declaration import (
    RAW_PREFIX,
    AssetName,
    DiscoveredKeys,
    Key,
    Source,
)
from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.listing import discover
from fryer.store.ledger_export import UtcDatetime

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.clock import Clock
    from fryer.core.graph import Graph
    from fryer.fetch.client import HttpClient
    from fryer.store.interface import KeyRef


class Listed(FrozenModel):
    # What one source's listing offered, or why it could not be read
    asset: AssetName
    started_at: UtcDatetime
    ended_at: UtcDatetime
    offered: frozenset[Key]
    error: str | None


class _Lister(FrozenModel):
    # A raw asset whose keys are what its source lists
    asset: AssetName
    source: Source
    keys: DiscoveredKeys


def _listers(*, graph: Graph) -> list[_Lister]:
    # Upstream first, as the graph orders its assets
    return [
        _Lister(asset=asset, source=declaration.source, keys=declaration.keys)
        for asset in graph.inputs
        if asset.startswith(RAW_PREFIX)
        and (declaration := graph.declarations[asset.removeprefix(RAW_PREFIX)])
        and declaration.source is not None
        and isinstance(declaration.keys, DiscoveredKeys)
    ]


def list_keys(
    *, graph: Graph, client: HttpClient, clock: Clock, into: Path
) -> tuple[Listed, ...]:
    """Ask each source that lists its keys what it offers now, one by one.

    A listing that cannot be read is a probe that failed, not a run that
    did: every other source is still asked.
    """
    listed: list[Listed] = []
    for lister in _listers(graph=graph):
        started = clock.now()
        offered: frozenset[Key] = frozenset()
        error = None
        try:
            offered = discover(
                client=client, source=lister.source, keys=lister.keys, into=into
            )
        except FetchError as failed:
            error = str(failed)
        listed.append(
            Listed(
                asset=lister.asset,
                started_at=started,
                ended_at=clock.now(),
                offered=offered,
                error=error,
            )
        )
    return tuple(listed)


def discovered_keys(
    *,
    graph: Graph,
    listed: tuple[Listed, ...],
    snapshot: Mapping[KeyRef, object],
) -> dict[AssetName, frozenset[Key]]:
    """Give each discovering asset the keys it is expected to have.

    What readers see is kept, so a key the source stops listing, as a page of
    the last five years drops its oldest, stays expected and current, and a
    source whose listing failed keeps the keys it had. Without listings, as for
    a plan, which does not reach the network, that is all there is.
    """
    offered = {each.asset: each.offered for each in listed}
    return {
        asset: frozenset(ref.key for ref in snapshot if ref.asset == asset)
        | offered.get(asset, frozenset())
        for asset in (lister.asset for lister in _listers(graph=graph))
    }
