from itertools import pairwise
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from fryer.core.clock import UtcDatetime
from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, RunId
from fryer.run.retries import RETRIES, Streak, retry_at, streaks
from fryer.run.status import published_snapshots, seen_snapshot
from fryer.store.interface import Keyed, KeyRef
from fryer.store.ledger_export import FetchRow, ProbeRow, StepAction, StepRow

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from fryer.store.exported import Exported


class Failing(FrozenModel):
    streak: Streak
    # When a run next tries it, its backoff passed
    retry_at: UtcDatetime


class SourceKey(FrozenModel):
    key: Key
    # What the source last sent, with the markers the next probe compares
    # against; None for a key whose every fetch failed
    newest: FetchRow | None
    # The fetch that brought the bytes the newest holds, so a fetch that came
    # back the same is no change
    changed: FetchRow | None
    # What the newest probe that asked after it saw; None for a key no probe
    # the ledger kept has asked after, as before step 8.7b
    probed: ProbeRow | None
    # What readers see of it; None before it was first published
    seen: ContentHash | None
    # None unless its last attempt failed
    failing: Failing | None


class Source(FrozenModel):
    asset: AssetName
    # Where its files came from, after any redirect
    hosts: tuple[str, ...]
    # The newest probe that asked it; None if none has yet
    probe: StepRow | None
    keys: tuple[SourceKey, ...]


def sources(*, exported: Exported) -> tuple[Source, ...]:
    # Each key's rows, grouped once rather than scanned for every key: the
    # probes gain a row for every held raw key on every run that probes
    fetched = _by_key(rows=exported.fetches)
    probed = {KeyRef.of(item=each): each for each in exported.probes}
    # Every raw key the ledger knows of, by its fetches and its fetch steps,
    # so a key whose every fetch failed is shown too
    refs = set(fetched)
    refs |= {
        KeyRef(asset=each.asset, key=each.key)
        for each in exported.steps
        if each.action == StepAction.FETCH
        and each.asset is not None
        and each.key is not None
    }
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    seen = seen_snapshot(exported=exported)
    # Every step, as the runner's backoff counts them, so a raw key its
    # validators held counts as failing as much as one whose fetch failed
    failing = streaks(steps=exported.steps)
    probes = [each for each in exported.steps if each.action == StepAction.PROBE]
    published = _published(exported=exported, snapshots=snapshots, probes=probes)
    return tuple(
        _source(
            asset=asset,
            keys=tuple(
                _key(
                    ref=ref,
                    fetches=fetched.get(ref, ()),
                    probed=probed.get(ref),
                    seen=seen.get(ref),
                    streak=failing.get(ref),
                )
                for ref in sorted(refs, key=lambda each: each.key)
                if ref.asset == asset
            ),
            fetches=exported.fetches,
            probes=probes,
            published=published,
        )
        for asset in sorted({ref.asset for ref in refs})
    )


def _source(
    *,
    asset: AssetName,
    keys: tuple[SourceKey, ...],
    fetches: Sequence[FetchRow],
    probes: Sequence[StepRow],
    published: Mapping[RunId, frozenset[AssetName]],
) -> Source:
    own = [each for each in fetches if each.asset == asset]
    return Source(
        asset=asset,
        hosts=tuple(sorted({urlsplit(each.final_url).netloc for each in own})),
        probe=_newest_probe(asset=asset, probes=probes, published=published),
        keys=keys,
    )


def _published(
    *,
    exported: Exported,
    snapshots: Mapping[RunId, Mapping[AssetName, Mapping[Key, ContentHash]]],
    probes: Iterable[StepRow],
) -> dict[RunId, frozenset[AssetName]]:
    # For each run that probed, the assets of the snapshot readers saw as it
    # started: the newest published by a run before it
    started = {each.run: each.started_at for each in exported.runs}
    published: dict[RunId, frozenset[AssetName]] = {}
    for probe in probes:
        before = [
            frozenset(assets)
            for run, assets in snapshots.items()
            if run != probe.run and started[run] < probe.started_at
        ]
        published[probe.run] = before[-1] if before else frozenset()
    return published


def _newest_probe(
    *,
    asset: AssetName,
    probes: Iterable[StepRow],
    published: Mapping[RunId, frozenset[AssetName]],
) -> StepRow | None:
    # A listing's probe names its asset. A run's probe of what readers see
    # names none, and asks only raw readers see, so it counts once a run
    # before it published the asset; raw its validators held was never asked
    asked = [
        each
        for each in probes
        if each.asset == asset or (each.asset is None and asset in published[each.run])
    ]
    if not asked:
        return None
    return max(asked, key=lambda each: each.started_at)


def _key(
    *,
    ref: KeyRef,
    fetches: Sequence[FetchRow],
    probed: ProbeRow | None,
    seen: ContentHash | None,
    streak: Streak | None,
) -> SourceKey:
    # fetches are the key's, oldest first, as the ledger recorded them
    return SourceKey(
        key=ref.key,
        newest=fetches[-1] if fetches else None,
        changed=_changed(fetches=fetches),
        probed=probed,
        seen=seen,
        failing=None
        if streak is None
        else Failing(streak=streak, retry_at=retry_at(streak=streak, retries=RETRIES)),
    )


def _by_key[R: Keyed](*, rows: Iterable[R]) -> dict[KeyRef, list[R]]:
    # Each key's rows, in the order the ledger recorded them
    grouped: dict[KeyRef, list[R]] = {}
    for each in rows:
        grouped.setdefault(KeyRef.of(item=each), []).append(each)
    return grouped


def _changed(*, fetches: Sequence[FetchRow]) -> FetchRow | None:
    changed = fetches[0] if fetches else None
    for before, after in pairwise(fetches):
        if after.content_hash != before.content_hash:
            changed = after
    return changed
