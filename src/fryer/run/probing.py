from enum import StrEnum
from typing import TYPE_CHECKING

from fryer.core.declaration import RAW_PREFIX
from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.probed import Probed
from fryer.run.cleared import cleared
from fryer.run.code import pattern_of, source_of
from fryer.run.discovery import located
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import AssetName
    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash, RunId
    from fryer.core.keys import ExpectedKey
    from fryer.fetch.client import HttpClient
    from fryer.store.ledger_export import CheckRow, FetchRow, SnapshotEntryRow


class Marker(StrEnum):
    # What a source sends that tells one version of a file from another, as a
    # reason names it
    ETAG = "ETag"
    LAST_MODIFIED = "Last-Modified"
    SIZE = "size"


class Probes(FrozenModel):
    # What each raw key readers see was found to be at its source, where the
    # source answered
    heads: dict[KeyRef, Probed]
    # The keys among them a run fetches again, each with why
    stale: dict[KeyRef, str]


def probe_held(  # noqa: PLR0913 - each is read once, by the run
    *,
    client: HttpClient,
    graph: Graph,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    snapshot: Mapping[KeyRef, ContentHash],
    listed: Mapping[KeyRef, str],
    fetches: Sequence[FetchRow],
    checks: Sequence[CheckRow],
    entries: Sequence[SnapshotEntryRow],
) -> Probes:
    # Only raw readers see is asked after: a key not fetched yet is fetched
    # anyway, and asking costs the source a request each
    heads: dict[KeyRef, Probed] = {}
    stale: dict[KeyRef, str] = {}
    for asset, keys in expected.items():
        if not asset.startswith(RAW_PREFIX):
            continue
        declaration = graph.declarations[asset.removeprefix(RAW_PREFIX)]
        source = source_of(declaration=declaration)
        probe = pattern_of(asset=asset, source=source).probe
        for each in keys:
            ref = KeyRef(asset=asset, key=each.key)
            held = snapshot.get(ref)
            if held is None:
                continue
            try:
                probed = probe(
                    client=client,
                    source=source,
                    located=located(
                        source=source,
                        keys=declaration.keys,
                        ref=ref,
                        listed=listed,
                        fetches=fetches,
                    ),
                )
            except FetchError as error:
                # The fetch that follows fails as loudly, or finds out by hashing
                stale[ref] = (
                    "the source could not be asked whether it changed, so it is "
                    f"fetched again: {error}"
                )
                continue
            heads[ref] = probed
            why = stale_reason(
                probed=probed,
                fetches=[fetch for fetch in fetches if KeyRef.of(item=fetch) == ref],
                held=held,
                checks=checks,
                entries=[entry for entry in entries if KeyRef.of(item=entry) == ref],
            )
            if why is not None:
                stale[ref] = why
    return Probes(heads=heads, stale=stale)


def stale_reason(
    *,
    probed: Probed,
    fetches: Sequence[FetchRow],
    held: ContentHash,
    checks: Sequence[CheckRow],
    entries: Sequence[SnapshotEntryRow],
) -> str | None:
    # fetches and entries are the key's, oldest first; held is what readers see
    # of it. The newest fetch is what the source last sent, whether readers see
    # it or it was held: fetched again unchanged, a held download would only be
    # held again
    if not fetches:
        return "no fetch of it is on record to compare the source with"
    newest = fetches[-1]
    if probed.url != newest.url:
        # Another file, as a release republished under a new item is, however
        # alike its markers are
        return (
            f"its file moved since run {newest.run} fetched it, from {newest.url}"
            f" to {probed.url}"
        )
    same = _compared(probed=probed, fetch=newest)
    if not same:
        return (
            "the source sends no ETag, Last-Modified or size to compare, so it "
            "is fetched again to be hashed"
        )
    changed = [marker for marker, equal in same.items() if not equal]
    if changed:
        return (
            f"the source changed since run {newest.run} fetched it: its "
            f"{', '.join(changed)} changed"
        )
    if newest.content_hash != held and cleared(fetch=newest, checks=checks):
        return _taken_up(fetch=newest, entries=entries)
    return None


def _taken_up(*, fetch: FetchRow, entries: Sequence[SnapshotEntryRow]) -> str:
    # Why a cleared fetch readers do not see is taken up, with no download.
    # Raw has no versions to reject, so what a rollback withdrew is taken up
    # again while its source still offers it; what is built from it is
    # rejected, and readers keep what they see of that
    rollback = _withdrawn_by(entries=entries, content=fetch.content_hash)
    if rollback is not None:
        return (
            f"withdrawn by rollback {rollback}, though the source still offers"
            f" what run {fetch.run} fetched, so it is taken up again"
        )
    # A run killed before it published what it fetched; the next takes it up
    return f"fetched again by run {fetch.run}, which did not publish it"


def _withdrawn_by(
    *, entries: Sequence[SnapshotEntryRow], content: ContentHash
) -> RunId | None:
    # The run whose snapshot first gave readers other content than the last
    # one to publish this: only a rollback takes published raw away without a
    # newer fetch
    withdrawn: RunId | None = None
    published = False
    for entry in entries:
        if entry.content_hash == content:
            published = True
            withdrawn = None
        elif published and withdrawn is None:
            withdrawn = entry.run
    return withdrawn


def unchanged(*, probed: Probed, fetch: FetchRow) -> bool:
    # Whether a fetch is of the file the source offers now: asked for where it
    # is now, and the same by every marker both give; one with none to compare
    # is never known to be
    same = _compared(probed=probed, fetch=fetch)
    return probed.url == fetch.url and bool(same) and all(same.values())


def _compared(*, probed: Probed, fetch: FetchRow) -> dict[Marker, bool]:
    # Whether each marker both the probe and the fetch give is the same
    same: dict[Marker, bool] = {}
    if probed.etag is not None and fetch.etag is not None:
        same[Marker.ETAG] = probed.etag == fetch.etag
    if probed.last_modified is not None and fetch.last_modified is not None:
        same[Marker.LAST_MODIFIED] = probed.last_modified == fetch.last_modified
    if probed.size is not None:
        same[Marker.SIZE] = probed.size == fetch.bytes
    return same
