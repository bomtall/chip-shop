from typing import TYPE_CHECKING

from fryer.run.lock import write_lock
from fryer.run.output import Removed, RetainOutput
from fryer.run.runner import LEDGER
from fryer.run.status import newest_run, published_snapshots
from fryer.run.unsettled import refuse_unsettled
from fryer.store.disk import DiskStore
from fryer.store.exported import exported
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    RunRow,
    SnapshotEntryRow,
    VersionRow,
    VersionStatus,
)
from fryer.store.lookup import ACCESS_CLASS

if TYPE_CHECKING:
    from collections.abc import Sequence
    from collections.abc import Set as AbstractSet
    from datetime import datetime, timedelta
    from pathlib import Path

    from fryer.core.clock import Clock
    from fryer.core.ids import ContentHash, RunId
    from fryer.core.settings import Settings

# A version the ledger may yet publish, or judge again once waived, whichever
# snapshot points at what readers see meanwhile
WAITING = frozenset({VersionStatus.PENDING, VersionStatus.HELD})


class RetentionError(Exception):
    pass


def retain(
    *,
    settings: Settings,
    clock: Clock,
    kept_for: timedelta,
    pinned: frozenset[RunId],
    dry_run: bool,
) -> RetainOutput:
    """Remove the snapshots and built objects retention no longer keeps.

    A snapshot is kept while current, while pinned, while the newest ledger
    export names it, and for kept_for once readers of current stopped seeing
    it; a built object while a kept snapshot
    points at it or the ledger may yet publish it or judge it again. Raw is
    kept for ever. Under the single-writer lock, so no run is part way through
    a publish, and snapshots go before the objects only they pointed at, so a
    kill at any point leaves every kept snapshot whole.
    """
    if settings.path_write is None:
        msg = "retention removes what a run wrote, so it needs FRYER_PATH_WRITE"
        raise RetentionError(msg)
    location = settings.path_write
    with write_lock(location=location):
        store = DiskStore(location=location)
        ledger = Ledger(folder=location / LEDGER)
        now = clock.now()
        runs = ledger.read(row_type=RunRow)
        recorded = {entry.run for entry in ledger.read(row_type=SnapshotEntryRow)}
        _refuse(store=store, runs=runs, recorded=recorded, pinned=pinned)
        snapshots = _expired(
            store=store,
            runs=runs,
            recorded=recorded,
            kept=pinned | _shown(location=location),
            before=now - kept_for,
        )
        kept = [run for run in store.runs() if run not in snapshots]
        objects = _unreferenced(
            store=store, kept=kept, versions=ledger.read(row_type=VersionRow)
        )
        if not dry_run:
            # Only the lock's holder may: any other write may be in progress
            store.sweep()
            for run in snapshots:
                store.discard(run=run)
            for each in objects:
                store.remove(content=each.content_hash)
    return RetainOutput(
        retained_at=now,
        dry_run=dry_run,
        replaced_before=now - kept_for,
        pinned=tuple(sorted(pinned)),
        snapshots=snapshots,
        objects=objects,
    )


def _refuse(
    *,
    store: DiskStore,
    runs: Sequence[RunRow],
    recorded: AbstractSet[RunId],
    pinned: frozenset[RunId],
) -> None:
    refuse_unsettled(runs=runs, recorded=recorded, store=store, refusal=RetentionError)
    # A run mistyped would keep nothing, and its snapshot would go
    unknown = sorted(pinned - set(store.runs()))
    if unknown:
        msg = f"no snapshot is kept for {', '.join(unknown)}, so none can be pinned"
        raise RetentionError(msg)


def _shown(*, location: Path) -> frozenset[RunId]:
    # The console and fryer status read the snapshot the newest export names,
    # which lags the ledger when a run ended but was stopped before exporting
    snapshots = published_snapshots(
        entries=exported(root=location / ACCESS_CLASS).snapshot_entries
    )
    newest = newest_run(snapshots=snapshots)
    return frozenset() if newest is None else frozenset({newest})


def _expired(
    *,
    store: DiskStore,
    runs: Sequence[RunRow],
    recorded: AbstractSet[RunId],
    kept: frozenset[RunId],
    before: datetime,
) -> tuple[RunId, ...]:
    # Runs are recorded in the order they started, one writer at a time, so
    # a later run that published and has ended had swapped current away from
    # an earlier one by then. A manifest the ledger does not record is kept:
    # the next run settles it
    order = {each.run: position for position, each in enumerate(runs)}
    expired: list[RunId] = []
    for run in store.runs():
        if run not in recorded or run in kept or store.is_current(run=run):
            continue
        replaced = _replaced_at(runs=runs[order[run] + 1 :], recorded=recorded)
        if replaced is not None and replaced < before:
            expired.append(run)
    return tuple(expired)


def _replaced_at(
    *, runs: Sequence[RunRow], recorded: AbstractSet[RunId]
) -> datetime | None:
    # None while no later run that published has ended
    return min(
        (
            each.ended_at
            for each in runs
            if each.run in recorded and each.ended_at is not None
        ),
        default=None,
    )


def _unreferenced(
    *, store: DiskStore, kept: Sequence[RunId], versions: Sequence[VersionRow]
) -> tuple[Removed, ...]:
    needed: set[ContentHash] = {
        version.content_hash for version in versions if version.status in WAITING
    }
    # Current too, though it names a kept manifest, so a current that names
    # none is refused before anything goes
    for at in (None, *kept):
        needed.update(store.snapshot(at=at).values())
    return tuple(
        Removed(content_hash=each, bytes=store.size(content=each))
        for each in store.contents()
        if each not in needed
    )
