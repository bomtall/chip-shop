from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.run.attempts import last_attempts
from fryer.run.nearest import nearest_first
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from fryer.core.declaration import AssetName, Key
    from fryer.core.ids import ContentHash
    from fryer.core.keys import ExpectedKey
    from fryer.run.planner import Holdings
    from fryer.store.ledger_export import StepRow, VersionRow


@dataclass(frozen=True, kw_only=True)
class Cost:
    # What working a key is likely to take; None where the ledger tells nothing
    bytes: int | None
    duration: timedelta | None
    spend_gbp: float | None


def estimate(
    *,
    refs: Iterable[KeyRef],
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    holdings: Holdings,
) -> dict[KeyRef, Cost]:
    # A key is likely to take what it took before, else what the nearest key of
    # its asset took, as an asset's keys grow or shrink slowly over time
    order = {
        asset: tuple(each.key for each in keys) for asset, keys in expected.items()
    }
    attempts = last_attempts(steps=holdings.steps)
    sizes = _by_asset(
        known=_sizes(
            snapshot=holdings.snapshot, versions=holdings.versions, steps=holdings.steps
        )
    )
    durations = _by_asset(
        known={
            ref: sum(
                (row.ended_at - row.started_at for row in rows if row.ended_at),
                timedelta(0),
            )
            # A step still open when its run was cut short tells no duration
            for ref, rows in attempts.items()
            if any(row.ended_at for row in rows)
        }
    )
    spends = _by_asset(
        known={
            ref: sum(row.spend_gbp for row in rows) for ref, rows in attempts.items()
        }
    )
    return {
        ref: Cost(
            bytes=_nearest(ref=ref, order=order[ref.asset], known=sizes),
            duration=_nearest(ref=ref, order=order[ref.asset], known=durations),
            spend_gbp=_nearest(ref=ref, order=order[ref.asset], known=spends),
        )
        for ref in refs
    }


def _sizes(
    *,
    snapshot: Mapping[KeyRef, ContentHash],
    versions: tuple[VersionRow, ...],
    steps: tuple[StepRow, ...],
) -> dict[KeyRef, int]:
    # Raw has no versions, so its size is what its last good fetch wrote
    sizes: dict[KeyRef, int] = {}
    for step in sorted(steps, key=lambda step: step.started_at):
        if (
            step.action == StepAction.FETCH
            and step.outcome == StepOutcome.SUCCEEDED
            and step.asset is not None
            and step.key is not None
        ):
            sizes[KeyRef(asset=step.asset, key=step.key)] = step.bytes_written
    # A table key's size is that of the version readers see, else the last
    # recorded, as the ledger lists versions in the order they were built
    seen: set[KeyRef] = set()
    for version in versions:
        ref = KeyRef.of(item=version)
        if ref not in seen:
            sizes[ref] = version.bytes
        if snapshot.get(ref) == version.content_hash:
            seen.add(ref)
    return sizes


def _by_asset[T](*, known: Mapping[KeyRef, T]) -> dict[AssetName, dict[Key, T]]:
    # Each asset's known values by key, so the nearest is looked up by key
    # alone: a plan with little history asks of nearly every key, and a KeyRef
    # made for each key of the asset's order each time cost far more
    grouped: dict[AssetName, dict[Key, T]] = {}
    for ref, value in known.items():
        grouped.setdefault(ref.asset, {})[ref.key] = value
    return grouped


def _nearest[T](
    *,
    ref: KeyRef,
    order: tuple[Key, ...],
    known: Mapping[AssetName, Mapping[Key, T]],
) -> T | None:
    held = known.get(ref.asset, {})
    if ref.key in held:
        return held[ref.key]
    nearest = nearest_first(
        order=order, key=ref.key, among=(key for key in order if key in held)
    )
    if not nearest:
        return None
    return held[nearest[0]]
