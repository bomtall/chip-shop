from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.declaration import ProofKind
from fryer.core.frozen import FrozenModel
from fryer.run.estimates import estimate
from fryer.run.order import WORKED
from fryer.run.output import KeyState, PlanOutput
from fryer.run.retries import RETRIES, waiting
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName, ProofLevel
    from fryer.core.keys import ExpectedKey
    from fryer.run.awaiting import Awaiting
    from fryer.run.estimates import Cost
    from fryer.run.key_filter import KeyFilter
    from fryer.run.output import PlannedKey
    from fryer.run.planner import Holdings


class Budget(FrozenModel):
    # The most one run may do, so a backfill spreads over several nights; a
    # backfill now is the same plan with a larger budget
    keys: int = Field(ge=0)
    bytes: int = Field(ge=0)
    duration: timedelta = Field(ge=timedelta(0))
    # Paid to outside services; zero until a hosted model is used
    spend_gbp: float = Field(ge=0, allow_inf_nan=False)


class BudgetLine(StrEnum):
    # As a cut key's reason names it
    KEYS = "key"
    BYTES = "byte"
    DURATION = "time"
    SPEND = "spend"


class LeftAlone(FrozenModel):
    # A key in a worked state that this run does not work, whatever its budget
    why: str = Field(min_length=1)
    # Whether readers see something under it, which what reads it is built from
    seen: bool


class Plan(FrozenModel):
    # What fryer plan prints: every key, those left for a later run saying so
    output: PlanOutput
    # The keys this run works on, in the order it works them
    taken: tuple[KeyRef, ...]
    # Those of them built as unpublished objects, given no pointer: rebuilt to
    # be compared with what readers see, or new keys of an asset whose logic
    # changed; readers see them only once promotion moves the asset (step 7.3)
    unpublished: frozenset[KeyRef]


# The states whose key, last attempted and failed, waits out its backoff
_RETRIED = frozenset({KeyState.FAILED, KeyState.STALE})


@dataclass(frozen=True, kw_only=True)
class _Totals:
    keys: int
    bytes: int
    duration: timedelta
    spend_gbp: float


def budgeted(  # noqa: PLR0913 - as next_plan passes them on
    *,
    plan: PlanOutput,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    holdings: Holdings,
    budget: Budget,
    refreshed: frozenset[KeyRef],
    waits: Awaiting,
    asked: KeyFilter,
) -> Plan:
    # plan is what fryer.run.planner made of the same expected keys and
    # holdings, refreshed what fryer.run.refresh found changed upstream, and
    # waits what fryer.run.awaiting found waiting for promotion
    alone = _left_alone(plan=plan, holdings=holdings, waits=waits)
    return cut(
        plan=plan,
        alone=alone,
        refreshed=refreshed,
        rebuilt=waits.rebuilt,
        withheld=waits.withheld,
        reads={
            KeyRef(asset=asset, key=each.key): tuple(
                KeyRef(asset=read, key=key)
                for read, read_keys in each.reads.items()
                for key in read_keys
            )
            for asset, keys in expected.items()
            for each in keys
        },
        pending=waits.pending,
        costs=estimate(
            refs=[
                KeyRef(asset=each.asset, key=each.key)
                for each in plan.keys
                if each.state in WORKED and _ref(key=each) not in alone
            ],
            expected=expected,
            holdings=holdings,
        ),
        budget=budget,
        asked=asked,
    )


def _left_alone(
    *, plan: PlanOutput, holdings: Holdings, waits: Awaiting
) -> dict[KeyRef, LeftAlone]:
    # A key reading one that waits for promotion waits with it, as readers see
    # it (step 7.1); a stale or failed key whose last attempt failed waits out
    # its backoff, whether it is rebuilt to be compared or refreshed by new data
    # upstream (step 6.4)
    due = waiting(steps=holdings.steps, retries=RETRIES, now=plan.planned_at)
    alone: dict[KeyRef, LeftAlone] = {}
    for each in plan.keys:
        ref = _ref(key=each)
        seen = ref in holdings.snapshot
        if ref in waits.behind:
            alone[ref] = LeftAlone(
                why=f"left as readers see it, as it reads"
                f" {_named(ref=waits.behind[ref])}, which waits for promotion",
                seen=seen,
            )
        elif ref in waits.trusted:
            alone[ref] = LeftAlone(why=_trusting(level=waits.trusted[ref]), seen=seen)
        elif each.state in _RETRIED and ref in due:
            alone[ref] = LeftAlone(
                why="left for a later run, waiting out its backoff until "
                f"{due[ref].isoformat()}",
                seen=seen,
            )
    return alone


def _trusting(*, level: ProofLevel) -> str:
    # Why a key its asset's proof level leaves unrebuilt is left as it is
    if level.kind == ProofKind.EXAMPLES:
        return (
            "left as readers see it, as its asset's proof level, examples,"
            " trusts its examples, so it is aliased with no rebuild"
        )
    return (
        f"left as readers see it, as its asset's proof level, {level.named()},"
        " rebuilds other keys, and it is aliased if they come out as readers"
        " see them"
    )


def cut(  # noqa: PLR0913 - each is worked out apart, so each is tested apart
    *,
    plan: PlanOutput,
    alone: Mapping[KeyRef, LeftAlone],
    refreshed: frozenset[KeyRef],
    rebuilt: frozenset[KeyRef],
    withheld: frozenset[KeyRef],
    reads: Mapping[KeyRef, tuple[KeyRef, ...]],
    pending: frozenset[KeyRef],
    costs: Mapping[KeyRef, Cost],
    budget: Budget,
    asked: KeyFilter,
) -> Plan:
    # Each asset's newest key is chosen before any asset's next, so the newest
    # data is usable while history fills in, and a key is taken only with every
    # key it waits for, as built without one it would only be built again next
    # run. A key that does not fit is passed over, not the end of the run, so one
    # large key does not hold back smaller ones. A key estimated at nothing costs
    # only its place in the key line. A key left alone costs nothing, and what
    # reads one readers see nothing under is left too, as the run leaves it.
    # Only a key asked for is chosen, so a backfill works what it asks for and
    # what that waits for, and nothing it would not use
    worked = [
        ref
        for ref in (_ref(key=each) for each in plan.keys if each.state in WORKED)
        if ref not in alone
    ]
    needs = _needs(
        worked=worked,
        reads=reads,
        pending=pending,
        alone=alone,
        refreshed=refreshed,
        rebuilt=rebuilt,
    )
    totals = _Totals(keys=0, bytes=0, duration=timedelta(0), spend_gbp=0.0)
    taken: set[KeyRef] = set()
    left = {ref: each.why for ref, each in alone.items()}
    # What waits for each key not asked for itself, from the first key asked for
    # that was left with it
    held: dict[KeyRef, KeyRef] = {}
    for ref in _newest_of_each_asset_first(worked=worked):
        if ref in taken or ref in left or not asked.asks(ref=ref):
            continue
        bundle = _bundle(ref=ref, needs=needs, taken=taken)
        behind = next((need for need in bundle if need in left), None)
        if behind is not None:
            how = "reads" if behind in reads[ref] else "waits for"
            left[ref] = (
                f"left for a later run, as it {how} {_named(ref=behind)},"
                " which is left too"
            )
            _hold(bundle=bundle, held=held)
            continue
        after = totals
        for each in bundle:
            after = _plus(totals=after, cost=costs[each])
        over = _over(totals=after, budget=budget)
        if over is not None:
            more = "" if len(bundle) == 1 else " with what it waits for"
            left[ref] = f"left for a later run, past the run's {over} budget{more}"
            _hold(bundle=bundle, held=held)
            continue
        totals = after
        taken.update(bundle)
    for ref in worked:
        if ref not in taken and ref not in left:
            left[ref] = (
                f"left for a later run with {_named(ref=held[ref])}, which waits for it"
                if ref in held
                else "left out, as not asked for"
            )
    # Taken, but published by nothing in the run, so the plan says so
    told = {
        **left,
        **dict.fromkeys(
            taken & rebuilt,
            "rebuilt unpublished, to be compared with what readers see",
        ),
        **dict.fromkeys(
            taken & withheld,
            "built unpublished, as its asset's logic changed, to be published"
            " with the rest of it",
        ),
    }
    return Plan(
        output=PlanOutput(
            planned_at=plan.planned_at,
            keys=tuple(
                each.model_copy(
                    update={"reason": f"{each.reason}; {told[_ref(key=each)]}"}
                )
                if _ref(key=each) in told
                else each
                for each in plan.keys
            ),
        ),
        taken=tuple(ref for ref in worked if ref in taken),
        unpublished=frozenset(taken & (rebuilt | withheld)),
    )


def _needs(  # noqa: PLR0913 - what cut worked out, passed on whole
    *,
    worked: list[KeyRef],
    reads: Mapping[KeyRef, tuple[KeyRef, ...]],
    pending: frozenset[KeyRef],
    alone: Mapping[KeyRef, LeftAlone],
    refreshed: frozenset[KeyRef],
    rebuilt: frozenset[KeyRef],
) -> dict[KeyRef, tuple[KeyRef, ...]]:
    # The keys each worked key waits for: worked ones, and those left alone that
    # readers see nothing under, which wait for nothing. An asset being rebuilt
    # moves as a whole, so what reads any of its unpublished keys waits for all;
    # a key refreshed by new data upstream moves alone, as no logic changed, and
    # waits for that data: one it reads that changed upstream but is left alone,
    # as raw waiting out its backoff, would build it as readers already see it
    moving = {ref.asset for ref in rebuilt if ref not in alone} | {
        ref.asset for ref in pending
    }
    of_asset: dict[AssetName, list[KeyRef]] = {}
    for ref in worked:
        of_asset.setdefault(ref.asset, []).append(ref)
    unseen = [ref for ref, each in alone.items() if not each.seen]
    behind = [ref for ref in alone if ref in refreshed]
    waitable = {*worked, *unseen}
    needs: dict[KeyRef, tuple[KeyRef, ...]] = dict.fromkeys([*unseen, *behind], ())
    for ref in worked:
        waits: dict[KeyRef, None] = {}
        for read in reads[ref]:
            if read.asset in moving and (read in waitable or read in pending):
                waits.update(dict.fromkeys(of_asset.get(read.asset, [])))
            if read in waitable or (ref in refreshed and read in behind):
                waits[read] = None
        needs[ref] = tuple(waits)
    return needs


def _newest_of_each_asset_first(*, worked: list[KeyRef]) -> list[KeyRef]:
    # Keys run newest first within an asset, so a key's place among its asset's
    # keys says how new it is, whatever its asset's keys look like
    places: dict[KeyRef, int] = {}
    counts: dict[AssetName, int] = {}
    for ref in worked:
        places[ref] = counts.get(ref.asset, 0)
        counts[ref.asset] = places[ref] + 1
    return sorted(worked, key=lambda ref: places[ref])


def _bundle(
    *,
    ref: KeyRef,
    needs: Mapping[KeyRef, tuple[KeyRef, ...]],
    taken: set[KeyRef],
) -> list[KeyRef]:
    # The key and every key it waits for, at any depth, that is not taken yet
    bundle = [ref]
    for each in bundle:
        bundle.extend(
            need for need in needs[each] if need not in taken and need not in bundle
        )
    return bundle


def _hold(*, bundle: list[KeyRef], held: dict[KeyRef, KeyRef]) -> None:
    # What the key first in the bundle waits for is held back with it, not
    # left out, as it was asked for with that key
    for need in bundle[1:]:
        held.setdefault(need, bundle[0])


def _plus(*, totals: _Totals, cost: Cost) -> _Totals:
    return _Totals(
        keys=totals.keys + 1,
        bytes=totals.bytes + (cost.bytes or 0),
        duration=totals.duration + (cost.duration or timedelta(0)),
        spend_gbp=totals.spend_gbp + (cost.spend_gbp or 0.0),
    )


def _over(*, totals: _Totals, budget: Budget) -> BudgetLine | None:
    # The first line passed, in the order the budget lists them
    if totals.keys > budget.keys:
        return BudgetLine.KEYS
    if totals.bytes > budget.bytes:
        return BudgetLine.BYTES
    if totals.duration > budget.duration:
        return BudgetLine.DURATION
    if totals.spend_gbp > budget.spend_gbp:
        return BudgetLine.SPEND
    return None


def _ref(*, key: PlannedKey) -> KeyRef:
    return KeyRef(asset=key.asset, key=key.key)


def _named(*, ref: KeyRef) -> str:
    return f"{ref.asset} {ref.key}"
