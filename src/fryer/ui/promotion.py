from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.declaration import AssetName
from fryer.core.frozen import FrozenModel
from fryer.core.ids import RunId
from fryer.run.promotion import last_promotions
from fryer.run.status import published_snapshots, seen_snapshot
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepOutcome, VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import Key, ProofLevel
    from fryer.core.ids import ContentHash
    from fryer.store.exported import Exported
    from fryer.store.ledger_export import StepRow, VersionRow


class PromotionState(StrEnum):
    # Rebuilt since its last decision, so the next run that asks for every
    # key decides it
    WAITING = auto()
    # Every key rebuilt came out as readers see it, so nothing was published
    ALIASED = auto()
    # Some differed and the change was declared, so it was published whole
    PROMOTED = auto()
    # Promoted, then a rollback withdrew what it published, so readers see the
    # old content again and the keys wait for a fix, as the plan says
    ROLLED_BACK = auto()
    # Some differed undeclared, so readers keep what they see of all of it
    HELD = auto()
    # Held, until a run found it no longer waiting, its change undone or
    # changed again
    HOLD_ENDED = auto()


class AssetPromotion(FrozenModel):
    asset: AssetName
    state: PromotionState
    # The run that last decided it; None for an asset never decided yet
    decided_in: RunId | None
    # Why it holds, as the run recorded it; None for any other state
    reason: str | None
    # Keys readers see, rebuilt unpublished since the last decision, and how
    # many of those differ from what readers see
    rebuilt: int
    differ: int
    # On an alias, the keys its proof level left unrebuilt, aliased as they were
    trusted: int
    # As the last decision's promote step recorded it; None for an asset never
    # decided, the end of a hold, and a step recorded before the ledger kept it
    decided_under: str | None
    # As the declaration says it now, which the export does not record; None
    # for an asset no longer declared
    proof: str | None


def promotions(
    *, exported: Exported, proofs: Mapping[AssetName, ProofLevel]
) -> tuple[AssetPromotion, ...]:
    # Every asset promotion has decided, or has a rebuild waiting for, by name
    decisions = last_promotions(steps=exported.steps)
    # A hold leaves its rebuilds pending, to be decided again, so only an
    # alias, a promotion or the end of a hold settles what was rebuilt
    settled = last_promotions(
        steps=[each for each in exported.steps if each.outcome != StepOutcome.HELD]
    )
    snapshots = published_snapshots(entries=exported.snapshot_entries)
    seen = seen_snapshot(exported=exported)
    order = {run.run: index for index, run in enumerate(exported.runs)}
    waiting = _waiting(
        versions=exported.versions,
        seen=seen,
        after={asset: order[step.run] for asset, step in settled.items()},
        order=order,
    )
    return tuple(
        _promotion(
            asset=asset,
            step=decisions.get(asset),
            rebuilt=waiting.get(asset, ()),
            exported=exported,
            snapshots=snapshots,
            seen=seen,
            level=proofs.get(asset),
        )
        for asset in sorted({*decisions, *waiting})
    )


def _promotion(  # noqa: PLR0913 - an asset, and what the export says of it
    *,
    asset: AssetName,
    step: StepRow | None,
    rebuilt: tuple[VersionRow, ...],
    exported: Exported,
    snapshots: Mapping[RunId, Mapping[AssetName, Mapping[Key, ContentHash]]],
    seen: Mapping[KeyRef, ContentHash],
    level: ProofLevel | None,
) -> AssetPromotion:
    held = step is not None and step.outcome == StepOutcome.HELD
    return AssetPromotion(
        asset=asset,
        state=_state(
            step=step,
            rebuilt=bool(rebuilt),
            snapshots=snapshots,
            versions=exported.versions,
        ),
        decided_in=None if step is None else step.run,
        reason=step.error if held else None,
        rebuilt=len(rebuilt),
        differ=sum(
            each.content_hash != seen[KeyRef(asset=asset, key=each.key)]
            for each in rebuilt
        ),
        trusted=0 if step is None else _trusted(versions=exported.versions, step=step),
        decided_under=_named(level=None if step is None else step.proof()),
        proof=_named(level=level),
    )


def _named(*, level: ProofLevel | None) -> str | None:
    return None if level is None else level.named()


def _waiting(
    *,
    versions: Sequence[VersionRow],
    seen: Mapping[KeyRef, ContentHash],
    after: Mapping[AssetName, int],
    order: Mapping[RunId, int],
) -> dict[AssetName, tuple[VersionRow, ...]]:
    # The newest pending version of each key readers see, built since what was
    # rebuilt of its asset was last settled. A run decides before it plans, so
    # what it rebuilds of an asset it decided waits for the next. The export
    # cannot say what data id a key has now, so a rebuild a later change
    # superseded is counted too
    newest: dict[KeyRef, VersionRow] = {}
    for version in versions:
        ref = KeyRef.of(item=version)
        if (
            version.status == VersionStatus.PENDING
            and ref in seen
            and order[version.run] >= after.get(version.asset, 0)
        ):
            newest[ref] = version
    found: dict[AssetName, tuple[VersionRow, ...]] = {}
    for ref, version in newest.items():
        found[ref.asset] = (*found.get(ref.asset, ()), version)
    return found


def _state(
    *,
    step: StepRow | None,
    rebuilt: bool,
    snapshots: Mapping[RunId, Mapping[AssetName, Mapping[Key, ContentHash]]],
    versions: Sequence[VersionRow],
) -> PromotionState:
    if step is not None and step.outcome == StepOutcome.HELD:
        return PromotionState.HELD
    if step is None or rebuilt:
        return PromotionState.WAITING
    if step.outcome == StepOutcome.SKIPPED:
        return PromotionState.HOLD_ENDED
    moved = _moved(snapshots=snapshots, step=step)
    if not moved:
        return PromotionState.ALIASED
    # A rollback records no promote step, only the versions it rejected, so a
    # promotion is withdrawn when what it moved is held by a rejected version
    withdrawn = any(
        version.status == VersionStatus.REJECTED
        and version.asset == step.asset
        and moved.get(version.key) == version.content_hash
        for version in versions
    )
    return PromotionState.ROLLED_BACK if withdrawn else PromotionState.PROMOTED


def _moved(
    *,
    snapshots: Mapping[RunId, Mapping[AssetName, Mapping[Key, ContentHash]]],
    step: StepRow,
) -> dict[Key, ContentHash | None]:
    # A promotion gives keys readers saw other content in the run's one
    # publish; an alias changes nothing readers see of them, though new keys
    # may be published beside them, and may publish nothing at all. Each key
    # moved, by the content the publish gave it, None for one it dropped
    runs = list(snapshots)
    if step.run not in runs[1:]:
        return {}
    at = runs.index(step.run)
    before = snapshots[runs[at - 1]].get(step.asset, {})
    after = snapshots[step.run].get(step.asset, {})
    return {
        key: after.get(key)
        for key, content in before.items()
        if after.get(key) != content
    }


def _trusted(*, versions: Sequence[VersionRow], step: StepRow) -> int:
    # A rebuild is decided by a later run than built it, so a version aliased
    # in the deciding run itself is one a proof level aliased unrebuilt
    return sum(
        version.asset == step.asset
        and version.run == step.run
        and version.status == VersionStatus.ALIASED
        for version in versions
    )
