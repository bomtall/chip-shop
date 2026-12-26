from typing import TYPE_CHECKING

from fryer.run.attempts import last_attempts
from fryer.run.output import AssetFreshness, HeldAsset, HeldKey, StatusOutput
from fryer.run.promotion import held_assets
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome
from fryer.validate.validator import Check

if TYPE_CHECKING:
    from datetime import datetime

    from fryer.core.declaration import AssetName, Key
    from fryer.core.ids import ContentHash, RunId
    from fryer.store.exported import Exported
    from fryer.store.ledger_export import CheckRow, SnapshotEntryRow


class StatusError(Exception):
    pass


def status(*, checked_at: datetime, exported: Exported) -> StatusOutput:
    # Judged from the ledger export alone, as every reader judges
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    seen = list(snapshots.values())[-1] if snapshots else {}
    return StatusOutput(
        checked_at=checked_at,
        last_run=exported.runs[-1] if exported.runs else None,
        held=tuple(_held(exported=exported, seen=seen)),
        held_assets=tuple(_held_assets(exported=exported)),
        freshness=tuple(_freshness(exported=exported, snapshots=snapshots)),
    )


def published_snapshots(
    *, entries: tuple[SnapshotEntryRow, ...]
) -> dict[RunId, dict[AssetName, dict[Key, ContentHash]]]:
    # Each published snapshot, oldest first, as the ledger recorded them
    snapshots: dict[RunId, dict[AssetName, dict[Key, ContentHash]]] = {}
    for entry in entries:
        keys = snapshots.setdefault(entry.run, {}).setdefault(entry.asset, {})
        keys[entry.key] = entry.content_hash
    return snapshots


def _held(
    *, exported: Exported, seen: dict[AssetName, dict[Key, ContentHash]]
) -> list[HeldKey]:
    # A hold stands while the key's last attempt was held and readers do not
    # see what it held, so content published under the key since, as a
    # waiver's release will be, ends it
    held: list[HeldKey] = []
    for ref, steps in last_attempts(steps=exported.steps).items():
        holding = next(
            (step for step in steps if step.outcome == StepOutcome.HELD), None
        )
        if holding is None:
            continue
        failed = _holding_checks(exported=exported, ref=ref, run=holding.run)
        if not failed:
            msg = (
                f"{ref.asset} {ref.key} was held in run {holding.run},"
                " but the ledger records no check that failed unwaived"
            )
            raise StatusError(msg)
        content = failed[0].content_hash
        if seen.get(ref.asset, {}).get(ref.key) == content:
            continue
        held.append(
            HeldKey(
                asset=ref.asset,
                key=ref.key,
                content_hash=content,
                failed_checks=tuple(
                    Check(
                        validator=check.validator,
                        column_name=check.column_name,
                        passed=check.passed,
                        measured=check.measured,
                        expected=check.expected,
                    )
                    for check in failed
                ),
                run=holding.run,
            )
        )
    return held


def _held_assets(*, exported: Exported) -> list[HeldAsset]:
    held: list[HeldAsset] = []
    for asset, step in sorted(held_assets(steps=exported.steps).items()):
        if step.error is None:
            msg = f"{asset} was held in run {step.run}, but the ledger records no why"
            raise StatusError(msg)
        held.append(HeldAsset(asset=asset, reason=step.error, run=step.run))
    return held


def _holding_checks(*, exported: Exported, ref: KeyRef, run: RunId) -> list[CheckRow]:
    # A waived check is recorded failed, as measured, but holds nothing, so
    # status lists only what is still failing, as the run's alert does
    waived = {
        (waiver.content_hash, waiver.validator, waiver.column_name, waiver.measured)
        for waiver in exported.waivers
        if waiver.run == run and KeyRef(asset=waiver.asset, key=waiver.key) == ref
    }
    return [
        check
        for check in exported.checks
        if check.run == run
        and KeyRef(asset=check.asset, key=check.key) == ref
        and not check.passed
        and (check.content_hash, check.validator, check.column_name, check.measured)
        not in waived
    ]


def _freshness(
    *,
    exported: Exported,
    snapshots: dict[RunId, dict[AssetName, dict[Key, ContentHash]]],
) -> list[AssetFreshness]:
    # An asset changed with the last snapshot that gave it other keys or content
    changed: dict[AssetName, RunId] = {}
    before: dict[AssetName, dict[Key, ContentHash]] = {}
    for run, assets in snapshots.items():
        for asset, keys in assets.items():
            if before.get(asset) != keys:
                changed[asset] = run
        before = assets
    return [
        AssetFreshness(
            asset=asset,
            # Newest is last in text order, as the planner takes it
            newest_key=max(before[asset]),
            changed_at=_published_at(run=changed[asset], exported=exported),
        )
        for asset in sorted(before)
    ]


def _published_at(*, run: RunId, exported: Exported) -> datetime:
    # A publish step ends once readers see the snapshot. One the next run
    # recorded has no step, so its time is lost; the run's start is the
    # earliest it can have been, which makes it look no fresher than it is
    ends = [
        step.ended_at
        for step in exported.steps
        if step.run == run
        and step.action == StepAction.PUBLISH
        and step.ended_at is not None
    ]
    if ends:
        return ends[0]
    return next(each.started_at for each in exported.runs if each.run == run)
