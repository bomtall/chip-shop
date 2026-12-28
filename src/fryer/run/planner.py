from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.core.data_id import DataIdParts, data_id, inputs_hash
from fryer.core.declaration import RAW_PREFIX, AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, DataId, Digest
from fryer.run.attempts import failed_attempts
from fryer.run.estimates import estimate
from fryer.run.logic import logic_changed
from fryer.run.order import WORKED, ordered
from fryer.run.output import KeyState, LogicPart, PlannedKey, PlanOutput
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepOutcome, StepRow, VersionRow, VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from fryer.core.keys import ExpectedKey


class AssetHashes(FrozenModel):
    # The parts of a data id every key of a table asset shares. They are worked
    # out before planning, as the code and environment hashes read files and run uv
    code_hash: Digest
    config_hash: Digest
    environment_hash: Digest

    def changed_from(self, *, then: AssetHashes) -> tuple[LogicPart, ...]:
        # Which parts differ from another build's, as the console and the
        # commands name them
        return tuple(
            LogicPart(name.removesuffix("_hash"))
            for name in AssetHashes.model_fields
            if getattr(self, name) != getattr(then, name)
        )


class Holdings(FrozenModel):
    # What a plan is judged against: what readers see now, and the ledger's record
    # of every version built and every step tried
    snapshot: dict[KeyRef, ContentHash]
    versions: tuple[VersionRow, ...]
    steps: tuple[StepRow, ...]


class PlanError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class _Known:
    snapshot: Mapping[KeyRef, ContentHash]
    versions: Mapping[KeyRef, list[VersionRow]]
    failed: Mapping[KeyRef, StepRow]
    unoffered: frozenset[KeyRef]
    changed: Mapping[KeyRef, str]
    # The table assets readers see any key of as built by other code, config
    # or environment than now (fryer.run.logic)
    moving: frozenset[AssetName]


@dataclass(frozen=True, kw_only=True)
class _Judged:
    key: PlannedKey
    # Readers will see after this run what they see now, so what reads it can be
    # judged by its data id; otherwise that waits until this key is built
    settled: bool


def plan(  # noqa: PLR0913 - a pure function of everything it judges by
    *,
    planned_at: datetime,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    holdings: Holdings,
    unoffered: frozenset[KeyRef],
    changed: Mapping[KeyRef, str],
) -> PlanOutput:
    # expected lists inputs before what reads them, so a key's reads are planned
    # before it is. unoffered holds the raw keys the source said it does not
    # offer, and changed those whose source probing found changed, each with why
    _refuse_unhashed(expected=expected, hashes=hashes)
    _refuse_unexpected(expected=expected, refs=unoffered, what="unoffered")
    _refuse_unexpected(expected=expected, refs=frozenset(changed), what="changed")
    recorded: dict[KeyRef, list[VersionRow]] = {}
    for version in holdings.versions:
        ref = KeyRef(asset=version.asset, key=version.key)
        recorded.setdefault(ref, []).append(version)
    known = _Known(
        snapshot=holdings.snapshot,
        versions=recorded,
        failed=failed_attempts(steps=holdings.steps),
        unoffered=unoffered,
        changed=changed,
        moving=frozenset(
            asset
            for asset, keys in expected.items()
            if not asset.startswith(RAW_PREFIX)
            and logic_changed(
                refs=[KeyRef(asset=asset, key=each.key) for each in keys],
                hashes=hashes[asset],
                snapshot=holdings.snapshot,
                versions=holdings.versions,
            )
        ),
    )
    judged: dict[KeyRef, _Judged] = {}
    for asset, keys in expected.items():
        for each in keys:
            ref = KeyRef(asset=asset, key=each.key)
            judged[ref] = (
                _raw(ref=ref, known=known)
                if asset.startswith(RAW_PREFIX)
                else _table(
                    ref=ref,
                    reads=each.reads,
                    hashes=hashes[asset],
                    known=known,
                    judged=judged,
                )
            )
    keys = ordered(keys=tuple(each.key for each in judged.values()))
    costs = estimate(
        refs=[_ref(key=each) for each in keys if each.state in WORKED],
        expected=expected,
        holdings=holdings,
    )
    # Cut to a run's budget afterwards, by fryer.run.budget
    return PlanOutput(
        planned_at=planned_at,
        keys=tuple(
            each.model_copy(update={"estimated_bytes": costs[_ref(key=each)].bytes})
            if _ref(key=each) in costs
            else each
            for each in keys
        ),
    )


def _raw(*, ref: KeyRef, known: _Known) -> _Judged:
    # Raw is named by its bytes alone, so held raw is current unless probing
    # found its source changed, which the plan cannot see for itself
    if ref in known.snapshot:
        if ref in known.changed:
            return _unsettled(ref=ref, state=KeyState.STALE, reason=known.changed[ref])
        return _settled(ref=ref, reason="fetched")
    if ref in known.unoffered:
        return _unsettled(
            ref=ref,
            state=KeyState.UNAVAILABLE,
            reason="the source does not offer it yet",
        )
    if ref in known.failed:
        return _failed(ref=ref, step=known.failed[ref])
    return _unsettled(ref=ref, state=KeyState.MISSING, reason="not fetched yet")


def _table(
    *,
    ref: KeyRef,
    reads: Mapping[AssetName, tuple[Key, ...]],
    hashes: AssetHashes,
    known: _Known,
    judged: Mapping[KeyRef, _Judged],
) -> _Judged:
    refs = [
        KeyRef(asset=asset, key=key) for asset, keys in reads.items() for key in keys
    ]
    _refuse_unordered(ref=ref, refs=refs, judged=judged)
    # An input this run builds first changes this key's data id, or leaves it,
    # only once built, so this key waits for it; otherwise two runs would be
    # needed to carry one change down a level of the graph
    behind = [
        read for read in refs if read not in known.snapshot or not judged[read].settled
    ]
    if not behind:
        built = _built(
            ref=ref,
            now=data_id(parts=_parts(reads=reads, hashes=hashes, known=known)),
            known=known,
        )
        if built is not None:
            return built
    waiting = [read for read in refs if judged[read].key.state == KeyState.UNAVAILABLE]
    if waiting:
        return _unsettled(
            ref=ref,
            state=KeyState.UNAVAILABLE,
            reason=f"reads {_named(ref=waiting[0])}, which is unavailable",
        )
    if ref in known.failed:
        return _failed(ref=ref, step=known.failed[ref])
    held = known.snapshot.get(ref)
    if held is None:
        return _unsettled(ref=ref, state=KeyState.MISSING, reason="not built yet")
    versions = [
        version
        for version in known.versions.get(ref, [])
        if version.content_hash == held
    ]
    return _unsettled(
        ref=ref,
        state=KeyState.STALE,
        reason=(
            _waits(read=behind[0], known=known, judged=judged)
            if behind
            else _changes(
                parts=_parts(reads=reads, hashes=hashes, known=known),
                versions=versions,
            )
        ),
    )


def _parts(
    *,
    reads: Mapping[AssetName, tuple[Key, ...]],
    hashes: AssetHashes,
    known: _Known,
) -> DataIdParts:
    return data_id_parts(reads=reads, hashes=hashes, snapshot=known.snapshot)


def data_id_parts(
    *,
    reads: Mapping[AssetName, tuple[Key, ...]],
    hashes: AssetHashes,
    snapshot: Mapping[KeyRef, ContentHash],
) -> DataIdParts:
    # A table key's data id, built from what readers see of every key it reads
    return DataIdParts(
        **hashes.model_dump(),
        inputs_hash=inputs_hash(
            inputs={
                asset: {key: snapshot[KeyRef(asset=asset, key=key)] for key in keys}
                for asset, keys in reads.items()
            }
        ),
    )


def _built(*, ref: KeyRef, now: DataId, known: _Known) -> _Judged | None:
    versions = [
        version for version in known.versions.get(ref, []) if version.data_id == now
    ]
    statuses = {version.status for version in versions}
    # What readers see, whatever became of that version since
    if any(version.content_hash == known.snapshot.get(ref) for version in versions):
        return _settled(ref=ref, reason="data id matches")
    # A new key built while its asset's logic changed, whose asset readers now
    # see all of as built now, as when every key came out of its rebuild as
    # readers see it: nothing is left to move with it, so it is taken up and
    # published, not built again
    if (
        VersionStatus.PENDING in statuses
        and ref not in known.snapshot
        and ref.asset not in known.moving
    ):
        return _unsettled(
            ref=ref,
            state=KeyState.MISSING,
            reason="data id matches a version not published yet, whose asset"
            " no longer waits for promotion",
        )
    # Waiting for the rest of its asset, so not rebuilt meanwhile; what reads it
    # waits until it is published
    if VersionStatus.PENDING in statuses:
        return _Judged(
            key=_planned(
                ref=ref,
                state=KeyState.CURRENT,
                reason="data id matches, waiting for the rest of its asset",
            ),
            settled=False,
        )
    # Built again it would come out the same, and a rollback withdrew that, so
    # readers keep what they see until a fix changes the data id
    if VersionStatus.REJECTED in statuses:
        return _settled(
            ref=ref, reason="its data id was rejected by a rollback; waiting for a fix"
        )
    return None


def _waits(*, read: KeyRef, known: _Known, judged: Mapping[KeyRef, _Judged]) -> str:
    state = judged[read].key.state
    if read not in known.snapshot:
        why = "not built yet"
    elif state == KeyState.CURRENT:
        why = "waiting to be published"
    else:
        why = f"{state} and built first"
    return f"reads {_named(ref=read)}, which is {why}"


def _changes(*, parts: DataIdParts, versions: list[VersionRow]) -> str:
    # The parts that differ from every recorded version of what readers see
    changed = [
        name.removesuffix("_hash")
        for name in DataIdParts.model_fields
        if versions
        and all(getattr(version, name) != getattr(parts, name) for version in versions)
    ]
    if not changed:
        return "data id changed"
    return f"{', '.join(changed)} changed"


def _failed(*, ref: KeyRef, step: StepRow) -> _Judged:
    how = "was held" if step.outcome == StepOutcome.HELD else "failed"
    detail = "" if step.error is None else f": {step.error}"
    return _unsettled(
        ref=ref,
        state=KeyState.FAILED,
        reason=f"the last attempt, in run {step.run}, {how}{detail}",
    )


def _settled(*, ref: KeyRef, reason: str) -> _Judged:
    return _Judged(
        key=_planned(ref=ref, state=KeyState.CURRENT, reason=reason), settled=True
    )


def _unsettled(*, ref: KeyRef, state: KeyState, reason: str) -> _Judged:
    return _Judged(key=_planned(ref=ref, state=state, reason=reason), settled=False)


def _planned(*, ref: KeyRef, state: KeyState, reason: str) -> PlannedKey:
    # Estimated once every key is judged, from what its neighbours took too
    return PlannedKey(
        asset=ref.asset, key=ref.key, state=state, reason=reason, estimated_bytes=None
    )


def _ref(*, key: PlannedKey) -> KeyRef:
    return KeyRef(asset=key.asset, key=key.key)


def _named(*, ref: KeyRef) -> str:
    return f"{ref.asset} {ref.key}"


def _refuse_unhashed(
    *,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
) -> None:
    tables = {asset for asset in expected if not asset.startswith(RAW_PREFIX)}
    problems = [f"no hashes for {asset}" for asset in sorted(tables - set(hashes))]
    problems += [
        f"hashes for {asset}, which is not an expected table"
        for asset in sorted(set(hashes) - tables)
    ]
    if problems:
        msg = f"cannot plan: {'; '.join(problems)}"
        raise PlanError(msg)


def _refuse_unordered(
    *, ref: KeyRef, refs: list[KeyRef], judged: Mapping[KeyRef, _Judged]
) -> None:
    unplanned = [_named(ref=read) for read in refs if read not in judged]
    if unplanned:
        msg = (
            f"cannot plan {_named(ref=ref)}: it reads {', '.join(unplanned)}, "
            "which is not expected before it"
        )
        raise PlanError(msg)


def _refuse_unexpected(
    *,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    refs: frozenset[KeyRef],
    what: str,
) -> None:
    raw = {
        KeyRef(asset=asset, key=each.key)
        for asset, keys in expected.items()
        if asset.startswith(RAW_PREFIX)
        for each in keys
    }
    stray = sorted(_named(ref=ref) for ref in refs - raw)
    if stray:
        msg = f"only expected raw keys can be {what}, not {', '.join(stray)}"
        raise PlanError(msg)
