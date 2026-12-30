from typing import TYPE_CHECKING

from fryer.run.logic import logic_changed
from fryer.run.proof import IN_FULL
from fryer.run.published import publish_record
from fryer.run.withdrawn import record_rollback
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.clock import Clock
    from fryer.core.declaration import AssetName, ProofLevel
    from fryer.core.ids import ContentHash, RunId
    from fryer.run.code import CodeHashes
    from fryer.store.disk import DiskStore
    from fryer.store.interface import KeyRef
    from fryer.store.ledger import Ledger
    from fryer.store.ledger_export import Row


def settle_publishes(
    *, store: DiskStore, ledger: Ledger, clock: Clock, hashes: CodeHashes
) -> None:
    # A run killed after it swapped current, but before the ledger recorded
    # that, left a snapshot readers see and the ledger does not know of.
    # Every run settles this before it publishes, so only the newest such
    # manifest can be current; one killed before its swap left a manifest
    # readers never saw, which is discarded, and its versions stay pending,
    # to be taken up by this run
    recorded = {entry.run for entry in ledger.read(row_type=SnapshotEntryRow)}
    # Every run and backfill plans before it publishes; a rollback plans
    # nothing, so a publish with no plan is one
    planned = {
        step.run
        for step in ledger.read(row_type=StepRow)
        if step.action == StepAction.PLAN
    }
    # The publish a killed run's was made over: what readers saw before it
    over: RunId | None = None
    for each in ledger.read(row_type=RunRow):
        if each.run in recorded:
            over = each.run
        elif each.outcome == RunOutcome.INTERRUPTED and store.published(run=each.run):
            if not store.is_current(run=each.run):
                store.discard(run=each.run)
                continue
            before = {} if over is None else store.snapshot(at=over)
            if each.run in planned:
                record_published(
                    store=store,
                    ledger=ledger,
                    run=each.run,
                    rows=_promoted(
                        store=store,
                        ledger=ledger,
                        clock=clock,
                        run=each.run,
                        before=before,
                        hashes=hashes,
                    ),
                )
            else:
                record_rollback(
                    ledger=ledger,
                    store=store,
                    run=each.run,
                    before=before,
                    step=_settled(
                        clock=clock,
                        run=each.run,
                        action=StepAction.ROLLBACK,
                        asset=None,
                        proof=None,
                    ),
                )


def record_published(
    *, store: DiskStore, ledger: Ledger, run: RunId, rows: Sequence[Row]
) -> None:
    # Read back from the manifest, so the entries are what readers see
    record = publish_record(
        run=run,
        snapshot=store.snapshot(at=run),
        versions=ledger.read(row_type=VersionRow),
    )
    ledger.record_published(rows=[*record.entries, *rows], versions=record.pending)


def _settled(
    *,
    clock: Clock,
    run: RunId,
    action: StepAction,
    asset: AssetName | None,
    proof: ProofLevel | None,
) -> StepRow:
    # A step a killed run would have recorded with its publish, timed as
    # settled, as when the killed run took it is not known
    return StepRow(
        run=run,
        action=action,
        asset=asset,
        key=None,
        started_at=clock.now(),
        ended_at=clock.now(),
        bytes_written=0,
        spend_gbp=0.0,
        outcome=StepOutcome.SUCCEEDED,
        error=None,
        proof_kind=None if proof is None else proof.kind,
        proof_keys=None if proof is None else proof.keys,
    )


def _promoted(  # noqa: PLR0913 - what a killed publish is read back from
    *,
    store: DiskStore,
    ledger: Ledger,
    clock: Clock,
    run: RunId,
    before: Mapping[KeyRef, ContentHash],
    hashes: CodeHashes,
) -> list[StepRow]:
    # The promote steps a killed publish would have recorded with it. Nothing
    # but a promotion publishes a key of new logic beside the old, so an
    # asset readers saw built by other logic than now before the publish,
    # and see built as now after it, was promoted by it. An alias changes
    # nothing readers see, so it was recorded when decided
    after = store.snapshot(at=run)
    versions = ledger.read(row_type=VersionRow)
    promoted: list[StepRow] = []
    for asset, held in hashes.tables.items():
        refs = [ref for ref in after if ref.asset == asset]
        if logic_changed(
            refs=refs, hashes=held, snapshot=before, versions=versions
        ) and not logic_changed(
            refs=refs, hashes=held, snapshot=after, versions=versions
        ):
            # A promotion is of a declared change, which is rebuilt in
            # full whatever the asset's proof level (fryer.run.proof)
            promoted.append(
                _settled(
                    clock=clock,
                    run=run,
                    action=StepAction.PROMOTE,
                    asset=asset,
                    proof=IN_FULL,
                )
            )
    return promoted
