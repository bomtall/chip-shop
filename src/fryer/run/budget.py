from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.run.estimates import estimate
from fryer.run.order import WORKED
from fryer.run.output import KeyState, PlanOutput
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
    return cut(
        plan=plan,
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
                if each.state in WORKED
            ],
            expected=expected,
            holdings=holdings,
        ),
        budget=budget,
    )


def cut(
    *,
    plan: PlanOutput,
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
    # only its place in the key line
    worked = [_ref(key=each) for each in plan.keys if each.state in WORKED]
    needs = _needs(plan=plan, worked=worked, reads=reads, pending=pending)
    totals = _Totals(keys=0, bytes=0, duration=timedelta(0), spend_gbp=0.0)
    taken: set[KeyRef] = set()
    left: dict[KeyRef, str] = {}
    for ref in _newest_of_each_asset_first(worked=worked):
        if ref in taken or ref in left:
            continue
        bundle = _bundle(ref=ref, needs=needs, taken=taken)
        behind = next((need for need in bundle if need in left), None)
        if behind is not None:
            how = "reads" if behind in reads[ref] else "waits for"
            left[ref] = f"as it {how} {_named(ref=behind)}, which is left too"
            continue
        after = totals
        for each in bundle:
            after = _plus(totals=after, cost=costs[each])
        over = _over(totals=after, budget=budget)
        if over is not None:
            more = "" if len(bundle) == 1 else " with what it waits for"
            left[ref] = f"past the run's {over} budget{more}"
            continue
        totals = after
        taken.update(bundle)
    return Plan(
        output=PlanOutput(
            planned_at=plan.planned_at,
            keys=tuple(
                each.model_copy(
                    update={
                        "reason": f"{each.reason}; left for a later run, "
                        f"{left[_ref(key=each)]}"
                    }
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
) -> dict[KeyRef, tuple[KeyRef, ...]]:
    # The worked keys each worked key waits for. An asset being rebuilt moves as
    # a whole, so what reads any of its unpublished keys waits for all of them
    moving = {each.asset for each in plan.keys if each.state == KeyState.STALE} | {
        ref.asset for ref in pending
    }
    of_asset: dict[AssetName, list[KeyRef]] = {}
    for ref in worked:
        of_asset.setdefault(ref.asset, []).append(ref)
    unpublished = set(worked) | pending
    needs: dict[KeyRef, tuple[KeyRef, ...]] = {}
    for ref in worked:
        waits: dict[KeyRef, None] = {}
        for read in reads[ref]:
            if read in unpublished:
                waits.update(
                    dict.fromkeys(
                        of_asset.get(read.asset, []) if read.asset in moving else [read]
                    )
                )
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
