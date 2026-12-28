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
    return StatusOutput(
        checked_at=checked_at,
        last_run=exported.runs[-1] if exported.runs else None,
        held=held_keys(exported=exported),
        held_assets=tuple(_held_assets(exported=exported)),
        freshness=freshness(exported=exported),
    )


def freshness(*, exported: Exported) -> tuple[AssetFreshness, ...]:
    # Each asset readers see, its newest key and when it last changed, as
    # status and every dashboard say it
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    return tuple(_freshness(exported=exported, snapshots=snapshots))


def published_snapshots(
    *, entries: tuple[SnapshotEntryRow, ...]
) -> dict[RunId, dict[AssetName, dict[Key, ContentHash]]]:
    # Each published snapshot, oldest first, as the ledger recorded them
    snapshots: dict[RunId, dict[AssetName, dict[Key, ContentHash]]] = {}
    for entry in entries:
        keys = snapshots.setdefault(entry.run, {}).setdefault(entry.asset, {})
        keys[entry.key] = entry.content_hash
    return snapshots


def newest_run(
    *, snapshots: dict[RunId, dict[AssetName, dict[Key, ContentHash]]]
) -> RunId | None:
    # The one place that says which snapshot readers see, so status, the plan
    # and the console judge the same one: the newest published, whatever it
    # holds; None before any run published
    return next(reversed(snapshots), None)


def seen_snapshot(*, exported: Exported) -> dict[KeyRef, ContentHash]:
    # What readers see, as the ledger's newest export recorded it: every key of
    # the newest published snapshot, by its content hash
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    newest = newest_run(snapshots=snapshots)
    if newest is None:
        return {}
    return {
        KeyRef(asset=asset, key=key): content
        for asset, keys in snapshots[newest].items()
        for key, content in keys.items()
    }


def held_keys(*, exported: Exported) -> tuple[HeldKey, ...]:
    # A hold stands while the key's last attempt was held and readers do not
    # see what it held, so content published under the key since, as a
    # waiver's release will be, ends it
    seen = seen_snapshot(exported=exported)
    held: list[HeldKey] = []
    for ref, steps in last_attempts(steps=exported.steps).items():
        holding = next(
            (step for step in steps if step.outcome == StepOutcome.HELD), None
        )
        if holding is None:
            continue
        failed = _failed_checks(
            exported=exported, ref=ref, run=holding.run, waived=False
        )
        if not failed:
            msg = (
                f"{ref.asset} {ref.key} was held in run {holding.run},"
                " but the ledger records no check that failed unwaived"
            )
            raise StatusError(msg)
        content = failed[0].content_hash
        if seen.get(ref) == content:
            continue
        held.append(
            HeldKey(
                asset=ref.asset,
                key=ref.key,
                content_hash=content,
                failed_checks=tuple(_check(row=check) for check in failed),
                run=holding.run,
            )
        )
    return tuple(held)


def waived_checks(*, exported: Exported, held: HeldKey) -> tuple[Check, ...]:
    # The checks of a held key that failed in the run that held it, but that a
    # waiver excused there, so they hold nothing
    return tuple(
        _check(row=check)
        for check in _failed_checks(
            exported=exported,
            ref=KeyRef.of(item=held),
            run=held.run,
            waived=True,
        )
    )


def _check(*, row: CheckRow) -> Check:
    return Check(
        validator=row.validator,
        column_name=row.column_name,
        passed=row.passed,
        measured=row.measured,
        expected=row.expected,
    )


def _held_assets(*, exported: Exported) -> list[HeldAsset]:
    held: list[HeldAsset] = []
    for asset, step in sorted(held_assets(steps=exported.steps).items()):
        if step.error is None:
            msg = f"{asset} was held in run {step.run}, but the ledger records no why"
            raise StatusError(msg)
        held.append(HeldAsset(asset=asset, reason=step.error, run=step.run))
    return held


def _failed_checks(
    *, exported: Exported, ref: KeyRef, run: RunId, waived: bool
) -> list[CheckRow]:
    # A waived check is recorded failed, as measured, but holds nothing, so
    # status lists only what is still failing, as the run's alert does, and
    # the waived ones apart
    return [
        check
        for check in exported.checks
        if check.run == run
        and KeyRef.of(item=check) == ref
        and not check.passed
        and excused(exported=exported, check=check) == waived
    ]


def excused(*, exported: Exported, check: CheckRow) -> bool:
    # A waiver applied in the run the check was recorded in, to the same
    # content and the same finding
    return any(
        waiver.run == check.run
        and KeyRef.of(item=waiver) == KeyRef.of(item=check)
        and (waiver.content_hash, waiver.validator, waiver.column_name, waiver.measured)
        == (check.content_hash, check.validator, check.column_name, check.measured)
        for waiver in exported.waivers
    )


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
