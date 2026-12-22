from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.run.estimates import estimate
from fryer.run.order import WORKED
from fryer.run.output import KeyState, PlanOutput
from fryer.run.retries import RETRIES, waiting
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.core.keys import ExpectedKey
    from fryer.run.estimates import Cost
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


@dataclass(frozen=True, kw_only=True)
class _Totals:
    keys: int
    bytes: int
    duration: timedelta
    spend_gbp: float


def budgeted(
    *,
    plan: PlanOutput,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    holdings: Holdings,
    budget: Budget,
) -> Plan:
    # plan is what fryer.run.planner made of the same expected keys and holdings
    alone = _left_alone(plan=plan, holdings=holdings)
    return cut(
        plan=plan,
        alone=alone,
        reads={
            KeyRef(asset=asset, key=each.key): tuple(
                KeyRef(asset=read, key=key)
                for read, read_keys in each.reads.items()
                for key in read_keys
            )
            for asset, keys in expected.items()
            for each in keys
        },
        pending=frozenset(
            KeyRef(asset=version.asset, key=version.key)
            for version in holdings.versions
            if version.status == VersionStatus.PENDING
        ),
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
    )


def _left_alone(*, plan: PlanOutput, holdings: Holdings) -> dict[KeyRef, LeftAlone]:
    # As step 6.3 settles: stale keys wait for promotion (phase 7), and so does a
    # failed key readers see something under, since building it again changes
    # what they see; any other failed key waits out its backoff
    due = waiting(steps=holdings.steps, retries=RETRIES, now=plan.planned_at)
    alone: dict[KeyRef, LeftAlone] = {}
    for each in plan.keys:
        ref = _ref(key=each)
        seen = ref in holdings.snapshot
        if each.state == KeyState.STALE or (each.state == KeyState.FAILED and seen):
            alone[ref] = LeftAlone(
                why="left as readers see it until promotion", seen=seen
            )
        elif each.state == KeyState.FAILED and ref in due:
            alone[ref] = LeftAlone(
                why="left for a later run, waiting out its backoff until "
                f"{due[ref].isoformat()}",
                seen=seen,
            )
    return alone


def cut(  # noqa: PLR0913 - each is worked out apart, so each is tested apart
    *,
    plan: PlanOutput,
    alone: Mapping[KeyRef, LeftAlone],
    reads: Mapping[KeyRef, tuple[KeyRef, ...]],
    pending: frozenset[KeyRef],
    costs: Mapping[KeyRef, Cost],
    budget: Budget,
) -> Plan:
    # Each asset's newest key is chosen before any asset's next, so the newest
    # data is usable while history fills in, and a key is taken only with every
    # key it waits for, as built without one it would only be built again next
    # run. A key that does not fit is passed over, not the end of the run, so one
    # large key does not hold back smaller ones. A key estimated at nothing costs
    # only its place in the key line. A key left alone costs nothing, and what
    # reads one readers see nothing under is left too, as the run leaves it
    worked = [
        ref
        for ref in (_ref(key=each) for each in plan.keys if each.state in WORKED)
        if ref not in alone
    ]
    needs = _needs(plan=plan, worked=worked, reads=reads, pending=pending, alone=alone)
    totals = _Totals(keys=0, bytes=0, duration=timedelta(0), spend_gbp=0.0)
    taken: set[KeyRef] = set()
    left = {ref: each.why for ref, each in alone.items()}
    for ref in _newest_of_each_asset_first(worked=worked):
        if ref in taken or ref in left:
            continue
        bundle = _bundle(ref=ref, needs=needs, taken=taken)
        behind = next((need for need in bundle if need in left), None)
        if behind is not None:
            how = "reads" if behind in reads[ref] else "waits for"
            left[ref] = (
                f"left for a later run, as it {how} {_named(ref=behind)},"
                " which is left too"
            )
            continue
        after = totals
        for each in bundle:
            after = _plus(totals=after, cost=costs[each])
        over = _over(totals=after, budget=budget)
        if over is not None:
            more = "" if len(bundle) == 1 else " with what it waits for"
            left[ref] = f"left for a later run, past the run's {over} budget{more}"
            continue
        totals = after
        taken.update(bundle)
    return Plan(
        output=PlanOutput(
            planned_at=plan.planned_at,
            keys=tuple(
                each.model_copy(
                    update={"reason": f"{each.reason}; {left[_ref(key=each)]}"}
                )
                if _ref(key=each) in left
                else each
                for each in plan.keys
            ),
        ),
        taken=tuple(ref for ref in worked if ref in taken),
    )


def _needs(
    *,
    plan: PlanOutput,
    worked: list[KeyRef],
    reads: Mapping[KeyRef, tuple[KeyRef, ...]],
    pending: frozenset[KeyRef],
    alone: Mapping[KeyRef, LeftAlone],
) -> dict[KeyRef, tuple[KeyRef, ...]]:
    # The keys each worked key waits for: worked ones, and those left alone that
    # readers see nothing under, which wait for nothing. An asset being rebuilt
    # moves as a whole, so what reads any of its unpublished keys waits for all
    moving = {
        each.asset
        for each in plan.keys
        if each.state == KeyState.STALE and _ref(key=each) not in alone
    } | {ref.asset for ref in pending}
    of_asset: dict[AssetName, list[KeyRef]] = {}
    for ref in worked:
        of_asset.setdefault(ref.asset, []).append(ref)
    unseen = [ref for ref, each in alone.items() if not each.seen]
    waitable = {*worked, *unseen}
    needs: dict[KeyRef, tuple[KeyRef, ...]] = dict.fromkeys(unseen, ())
    for ref in worked:
        waits: dict[KeyRef, None] = {}
        for read in reads[ref]:
            if read.asset in moving and (read in waitable or read in pending):
                waits.update(dict.fromkeys(of_asset.get(read.asset, [])))
            if read in waitable:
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
