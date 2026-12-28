from typing import TYPE_CHECKING

from fryer.run.lock import write_lock
from fryer.run.output import RollbackOutput
from fryer.run.run_id import new_run_id
from fryer.run.runner import LEDGER
from fryer.run.withdrawn import record_rollback, rejected_back
from fryer.store.disk import DiskStore
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
)
from fryer.store.lookup import ACCESS_CLASS

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.clock import Clock
    from fryer.core.ids import ContentHash, RunId
    from fryer.core.settings import Settings
    from fryer.run.code import Code
    from fryer.store.interface import KeyRef


class RollbackError(Exception):
    pass


def rollback(
    *, settings: Settings, clock: Clock, code: Code, to: RunId
) -> RollbackOutput:
    # Readers see again what an earlier run published, in one swap, as a run
    # of its own under the single-writer lock; every version it withdraws is
    # rejected, so the next run does not simply publish it again. Raw has no
    # versions: while its source still offers what was withdrawn, the next run
    # takes that up again, and leaves what reads it as readers see it. Nothing
    # is built or fetched, so committed code is not required even in production
    if settings.path_write is None:
        msg = "a rollback writes, so it needs FRYER_PATH_WRITE"
        raise RollbackError(msg)
    location = settings.path_write
    with write_lock(location=location):
        store = DiskStore(location=location)
        # Only the lock's holder may: any other write may be in progress
        store.sweep()
        ledger = Ledger(folder=location / LEDGER)
        # Refused before anything is recorded
        before = store.snapshot(at=None)
        _refuse(ledger=ledger, store=store, to=to, before=before)
        started = clock.now()
        run = new_run_id(started_at=started)
        begun = RunRow(
            run=run,
            started_at=started,
            ended_at=None,
            git_sha=code.git_sha,
            git_dirty=code.git_dirty,
            image_digest=code.image_digest,
            # Until it ends, so one killed part way says so, and the next run,
            # finding it planned nothing, settles it as a rollback (step 6.6)
            outcome=RunOutcome.INTERRUPTED,
        )
        ledger.record(rows=[begun])
        store.roll_back(run=run, to=to)
        withdrawn = record_rollback(
            ledger=ledger,
            store=store,
            run=run,
            before=before,
            step=StepRow(
                run=run,
                action=StepAction.ROLLBACK,
                asset=None,
                key=None,
                started_at=started,
                ended_at=clock.now(),
                bytes_written=0,
                spend_gbp=0.0,
                outcome=StepOutcome.SUCCEEDED,
                error=None,
            ),
        )
        ended = RunRow.model_validate(
            {
                **begun.model_dump(),
                "ended_at": clock.now(),
                "outcome": RunOutcome.SUCCEEDED,
            }
        )
        ledger.end_run(run=ended)
        ledger.export(root=location / ACCESS_CLASS, run=run)
    return RollbackOutput(run=ended, to=to, withdrawn=withdrawn)


def _refuse(
    *,
    ledger: Ledger,
    store: DiskStore,
    to: RunId,
    before: Mapping[KeyRef, ContentHash],
) -> None:
    recorded = {entry.run for entry in ledger.read(row_type=SnapshotEntryRow)}
    # A publish readers see that the ledger missed, as a run killed after its
    # swap leaves, is settled by the next run, which needs the code's hashes
    # to tell a promotion; rolled back over, it would be discarded unrecorded
    unsettled = [
        each.run
        for each in ledger.read(row_type=RunRow)
        if each.run not in recorded and store.is_current(run=each.run)
    ]
    if unsettled:
        msg = (
            f"readers see what run {unsettled[0]} published, which the ledger"
            " has not recorded yet; a run records it, so run fryer run first"
        )
        raise RollbackError(msg)
    if to not in recorded:
        msg = f"run {to} published no snapshot the ledger records"
        raise RollbackError(msg)
    after = store.snapshot(at=to)
    if after == before:
        msg = f"readers already see what run {to} published"
        raise RollbackError(msg)
    # The store refuses this too, but only once the rollback's run is recorded
    missing = sorted(
        str(each) for each in set(after.values()) if not store.holds(content=each)
    )
    if missing:
        msg = (
            f"run {to} published objects the store no longer holds, so readers"
            f" cannot see them again: {', '.join(missing)}"
        )
        raise RollbackError(msg)
    again = rejected_back(
        before=before, after=after, versions=ledger.read(row_type=VersionRow)
    )
    if again:
        msg = (
            f"run {to} published what a rollback withdrew since, which is not"
            f" published again: {', '.join(again)}"
        )
        raise RollbackError(msg)
