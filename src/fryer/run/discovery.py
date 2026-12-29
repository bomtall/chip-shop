from typing import TYPE_CHECKING

from fryer.core.declaration import (
    RAW_PREFIX,
    AssetName,
    DiscoveredKeys,
    Key,
    NewestKeys,
    Source,
)
from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.listing import discover
from fryer.fetch.located import Located, locate
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import UtcDatetime

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    from fryer.core.clock import Clock
    from fryer.core.declaration import Keys
    from fryer.core.graph import Graph
    from fryer.fetch.client import HttpClient
    from fryer.store.ledger_export import FetchRow


class Listed(FrozenModel):
    # What one source's listing offered, or why it could not be read
    asset: AssetName
    started_at: UtcDatetime
    ended_at: UtcDatetime
    # Each key with its file's url
    offered: dict[Key, str]
    error: str | None


class _Lister(FrozenModel):
    # A raw asset whose keys are what its source lists, or whose one key's
    # file is the newest its source links to
    asset: AssetName
    source: Source
    keys: DiscoveredKeys | NewestKeys


def _listers(*, graph: Graph) -> list[_Lister]:
    # Upstream first, as the graph orders its assets
    return [
        _Lister(asset=asset, source=declaration.source, keys=declaration.keys)
        for asset in graph.inputs
        if asset.startswith(RAW_PREFIX)
        and (declaration := graph.declarations[asset.removeprefix(RAW_PREFIX)])
        and declaration.source is not None
        and isinstance(declaration.keys, DiscoveredKeys | NewestKeys)
    ]


def list_keys(
    *, graph: Graph, client: HttpClient, clock: Clock, into: Path
) -> tuple[Listed, ...]:
    """Ask each source that lists its keys what it offers now, one by one.

    A source whose one key holds a whole series is asked for its newest file.
    A listing that cannot be read is a probe that failed, not a run that
    did: every other source is still asked.
    """
    listed: list[Listed] = []
    for lister in _listers(graph=graph):
        started = clock.now()
        offered: dict[Key, str] = {}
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
    offered = {each.asset: frozenset(each.offered) for each in listed}
    # The one key of a series whose newest file is listed is declared, not
    # discovered
    discovering = [
        lister.asset
        for lister in _listers(graph=graph)
        if isinstance(lister.keys, DiscoveredKeys)
    ]
    return {
        asset: frozenset(ref.key for ref in snapshot if ref.asset == asset)
        | offered.get(asset, frozenset())
        for asset in discovering
    }


def listed_urls(*, listed: tuple[Listed, ...]) -> dict[KeyRef, str]:
    # Where each key a listing offered this run is, by its asset and key
    return {
        KeyRef(asset=each.asset, key=key): url
        for each in listed
        for key, url in each.offered.items()
    }


def located(
    *,
    source: Source,
    keys: Keys | None,
    ref: KeyRef,
    listed: Mapping[KeyRef, str],
    fetches: Sequence[FetchRow],
) -> Located:
    # Where a raw key's file is: as listed this run, else as its newest fetch
    # recorded, for a source whose keys' urls only a listing gives
    fetched = [
        fetch.url
        for fetch in fetches
        if fetch.asset == ref.asset and fetch.key == ref.key
    ]
    return locate(
        source=source,
        keys=keys,
        key=ref.key,
        listed=listed.get(ref),
        fetched=fetched[-1] if fetched else None,
    )
