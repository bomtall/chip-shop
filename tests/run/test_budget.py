from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from fryer.core.keys import ExpectedKey
from fryer.run.awaiting import Awaiting
from fryer.run.budget import Budget, budgeted, cut
from fryer.run.estimates import Cost
from fryer.run.key_filter import EVERY_KEY, KeyFilter
from fryer.run.output import KeyState, PlannedKey, PlanOutput
from fryer.run.planner import Holdings
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome, StepRow, VersionStatus
from tests.run.test_attempts import FIRST, step_row
from tests.run.test_estimates import synthetic_content, version_row

RAW = "raw.example.sales"
SALES = "example.sales"
DERIVED = "derived.sales_by_region"
NOTHING = Cost(bytes=None, duration=None, spend_gbp=None)
PLANNED_AT = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
WIDE = Budget(keys=100, bytes=10_000, duration=timedelta(hours=1), spend_gbp=1.0)
# Nothing waits for promotion
NO_WAITS = Awaiting(
    rebuilt=frozenset(),
    withheld=frozenset(),
    behind={},
    trusted={},
    pending=frozenset(),
)


def _key(*, asset: str, key: str, state: KeyState) -> PlannedKey:
    return PlannedKey(
        asset=asset, key=key, state=state, reason="not built yet", estimated_bytes=None
    )


def _raw(*, years: tuple[str, ...]) -> tuple[PlannedKey, ...]:
    return tuple(_key(asset=RAW, key=year, state=KeyState.MISSING) for year in years)


def _reasons(*, keys: tuple[PlannedKey, ...]) -> dict[str, str]:
    return {f"{each.asset} {each.key}": each.reason for each in keys}


def _refs(*, keys: tuple[PlannedKey, ...]) -> list[KeyRef]:
    return [KeyRef(asset=each.asset, key=each.key) for each in keys]


def _chain(*, years: tuple[str, ...], state: KeyState) -> tuple[PlannedKey, ...]:
    # A raw asset, a table of it and a table of that, by the same keys
    return (
        *_raw(years=years),
        *(
            _key(asset=asset, key=year, state=state)
            for asset in (SALES, DERIVED)
            for year in years
        ),
    )


def _by_year(*, keys: tuple[PlannedKey, ...]) -> dict[KeyRef, tuple[KeyRef, ...]]:
    # Each asset reads the one before it by the same key
    above = {SALES: RAW, DERIVED: SALES}
    return {
        KeyRef(asset=each.asset, key=each.key): (
            (KeyRef(asset=above[each.asset], key=each.key),)
            if each.asset in above
            else ()
        )
        for each in keys
    }


def test_keys_past_the_key_budget_are_left_for_a_later_run_and_say_so() -> None:
    keys = _raw(years=("2025", "2024", "2023"))

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads={KeyRef(asset=RAW, key=each.key): () for each in keys},
        pending=frozenset(),
        costs={KeyRef(asset=RAW, key=each.key): NOTHING for each in keys},
        budget=WIDE.model_copy(update={"keys": 2}),
        asked=EVERY_KEY,
    )

    assert done.taken == (KeyRef(asset=RAW, key="2025"), KeyRef(asset=RAW, key="2024"))
    assert _reasons(keys=done.output.keys) == {
        f"{RAW} 2025": "not built yet",
        f"{RAW} 2024": "not built yet",
        f"{RAW} 2023": "not built yet; left for a later run, past the run's key budget",
    }
    assert [each.state for each in done.output.keys] == [KeyState.MISSING] * 3


@pytest.mark.parametrize(
    ("cost", "budget", "line"),
    [
        (
            Cost(bytes=600, duration=None, spend_gbp=None),
            WIDE.model_copy(update={"bytes": 1_000}),
            "byte",
        ),
        (
            Cost(bytes=None, duration=timedelta(minutes=40), spend_gbp=None),
            WIDE,
            "time",
        ),
        (
            Cost(bytes=None, duration=None, spend_gbp=0.6),
            WIDE,
            "spend",
        ),
    ],
)
def test_a_key_that_does_not_fit_is_passed_over_for_one_that_does(
    cost: Cost, budget: Budget, line: str
) -> None:
    keys = _raw(years=("2025", "2024", "2023"))
    refs = [KeyRef(asset=RAW, key=each.key) for each in keys]

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=dict.fromkeys(refs, ()),
        # The middle key would pass the budget; the oldest has nothing on record
        pending=frozenset(),
        costs={refs[0]: cost, refs[1]: cost, refs[2]: NOTHING},
        budget=budget,
        asked=EVERY_KEY,
    )

    assert done.taken == (refs[0], refs[2])
    assert _reasons(keys=done.output.keys)[f"{RAW} 2024"] == (
        f"not built yet; left for a later run, past the run's {line} budget"
    )


def test_what_reads_a_key_left_out_is_left_too_at_any_depth() -> None:
    keys = _chain(years=("2025", "2024"), state=KeyState.MISSING)
    refs = _refs(keys=keys)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset(),
        # Too large for the run, so the older raw key waits
        costs={
            **dict.fromkeys(refs, NOTHING),
            KeyRef(asset=RAW, key="2024"): Cost(
                bytes=WIDE.bytes + 1, duration=None, spend_gbp=None
            ),
        },
        budget=WIDE,
        asked=EVERY_KEY,
    )

    assert done.taken == tuple(
        KeyRef(asset=asset, key="2025") for asset in (RAW, SALES, DERIVED)
    )
    reasons = _reasons(keys=done.output.keys)
    assert reasons[f"{SALES} 2024"] == (
        "not built yet; left for a later run, "
        f"as it reads {RAW} 2024, which is left too"
    )
    assert reasons[f"{DERIVED} 2024"] == (
        "not built yet; left for a later run, "
        f"as it reads {SALES} 2024, which is left too"
    )


def test_each_assets_newest_key_goes_before_any_assets_next() -> None:
    # A raw backfill larger than the run still leaves room for the newest table
    keys = _chain(years=("2025", "2024", "2023"), state=KeyState.MISSING)[:6]
    refs = _refs(keys=keys)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset(),
        costs=dict.fromkeys(refs, NOTHING),
        budget=WIDE.model_copy(update={"keys": 3}),
        asked=EVERY_KEY,
    )

    assert done.taken == (
        KeyRef(asset=RAW, key="2025"),
        KeyRef(asset=RAW, key="2024"),
        KeyRef(asset=SALES, key="2025"),
    )


def test_a_key_is_taken_only_with_what_it_waits_for() -> None:
    # The raw asset offers a newer key than the table reads yet
    raw = _raw(years=("2026", "2025"))
    sales = (_key(asset=SALES, key="2025", state=KeyState.MISSING),)
    keys = (*raw, *sales)
    refs = _refs(keys=keys)
    costs = dict.fromkeys(refs, Cost(bytes=400, duration=None, spend_gbp=None))

    taken = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset(),
        costs=costs,
        budget=WIDE,
        asked=EVERY_KEY,
    ).taken
    short = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset(),
        costs=costs,
        budget=WIDE.model_copy(update={"bytes": 1_000}),
        asked=EVERY_KEY,
    )

    # Chosen with the newest raw key, the table brings its own raw key along,
    # and works after it; short of room for both, the raw key goes alone
    assert taken == tuple(refs)
    assert short.taken == (refs[0], refs[1])
    assert _reasons(keys=short.output.keys)[f"{SALES} 2025"] == (
        "not built yet; left for a later run, "
        "past the run's byte budget with what it waits for"
    )


def test_a_key_is_taken_with_what_it_waits_for_at_any_depth() -> None:
    # The derived table reads no further than 2025 yet
    chain = _chain(years=("2026", "2025"), state=KeyState.MISSING)
    keys = (*chain[:4], chain[5])
    refs = _refs(keys=keys)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset(),
        costs=dict.fromkeys(refs, NOTHING),
        budget=WIDE.model_copy(update={"keys": 4}),
        asked=EVERY_KEY,
    )

    # With its table and raw key it would make five, so it waits for a later run
    assert done.taken == tuple(refs[:4])
    assert _reasons(keys=done.output.keys)[f"{DERIVED} 2025"] == (
        "not built yet; left for a later run, "
        "past the run's key budget with what it waits for"
    )


@pytest.mark.parametrize(
    "unpublished",
    [
        pytest.param(KeyState.STALE, id="being rebuilt"),
        pytest.param(KeyState.CURRENT, id="rebuilt, waiting to be published"),
    ],
)
def test_what_reads_an_asset_being_rebuilt_waits_for_all_of_it(
    unpublished: KeyState,
) -> None:
    # An asset moves as a whole, so while its older key waits for a later run,
    # what reads its newer key would read what readers cannot see yet
    keys = (
        _key(asset=SALES, key="2025", state=unpublished),
        _key(asset=SALES, key="2024", state=KeyState.STALE),
        _key(asset=DERIVED, key="2025", state=KeyState.STALE),
        _key(asset=DERIVED, key="2024", state=KeyState.STALE),
    )
    refs = _refs(keys=keys)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(refs[:2] if unpublished == KeyState.STALE else refs[1:2]),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset({refs[0]} if unpublished == KeyState.CURRENT else ()),
        costs={
            **dict.fromkeys(refs, NOTHING),
            refs[1]: Cost(bytes=WIDE.bytes + 1, duration=None, spend_gbp=None),
        },
        budget=WIDE,
        asked=EVERY_KEY,
    )

    assert done.taken == ((refs[0],) if unpublished == KeyState.STALE else ())
    reasons = _reasons(keys=done.output.keys)
    assert "; left for a later run, " in reasons[f"{DERIVED} 2025"]
    assert reasons[f"{DERIVED} 2024"] == (
        "not built yet; left for a later run, "
        f"as it reads {SALES} 2024, which is left too"
    )


def test_what_reads_an_asset_being_rebuilt_names_the_key_it_waits_for() -> None:
    keys = (
        _key(asset=SALES, key="2025", state=KeyState.STALE),
        _key(asset=SALES, key="2024", state=KeyState.STALE),
        _key(asset=DERIVED, key="2024", state=KeyState.MISSING),
        _key(asset=DERIVED, key="2023", state=KeyState.MISSING),
    )
    refs = _refs(keys=keys)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(refs[:2]),
        withheld=frozenset(),
        reads={**_by_year(keys=keys), refs[3]: (refs[0],)},
        pending=frozenset(),
        costs={
            **dict.fromkeys(refs, NOTHING),
            refs[1]: Cost(bytes=WIDE.bytes + 1, duration=None, spend_gbp=None),
        },
        budget=WIDE,
        asked=EVERY_KEY,
    )

    assert done.taken == (refs[0],)
    assert done.unpublished == {refs[0]}
    assert _reasons(keys=done.output.keys)[f"{DERIVED} 2023"] == (
        "not built yet; left for a later run, "
        f"as it waits for {SALES} 2024, which is left too"
    )


def test_a_new_key_of_an_asset_whose_logic_changed_is_built_unpublished() -> None:
    keys = (
        _key(asset=SALES, key="2025", state=KeyState.MISSING),
        _key(asset=SALES, key="2024", state=KeyState.STALE),
    )
    refs = [KeyRef(asset=SALES, key=each.key) for each in keys]

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(refs[1:]),
        withheld=frozenset(refs[:1]),
        reads=dict.fromkeys(refs, ()),
        pending=frozenset(),
        costs=dict.fromkeys(refs, Cost(bytes=1, duration=None, spend_gbp=None)),
        budget=WIDE,
        asked=EVERY_KEY,
    )

    assert done.taken == tuple(refs)
    assert done.unpublished == set(refs)
    assert _reasons(keys=done.output.keys)[f"{SALES} 2025"] == (
        "not built yet; built unpublished, as its asset's logic changed,"
        " to be published with the rest of it"
    )


def test_a_key_past_several_lines_names_the_first_the_budget_lists() -> None:
    keys = _raw(years=("2025", "2024"))
    refs = _refs(keys=keys)
    every = Cost(bytes=WIDE.bytes, duration=WIDE.duration, spend_gbp=WIDE.spend_gbp)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=dict.fromkeys(refs, ()),
        pending=frozenset(),
        costs=dict.fromkeys(refs, every),
        budget=WIDE.model_copy(update={"keys": 1}),
        asked=EVERY_KEY,
    )

    assert _reasons(keys=done.output.keys)[f"{RAW} 2024"] == (
        "not built yet; left for a later run, past the run's key budget"
    )


def test_a_version_waiting_for_the_rest_of_its_asset_holds_back_what_reads_it() -> None:
    pending = version_row(
        key="2025", content=synthetic_content(label="pending"), size=10
    )
    keys = (
        _key(asset=SALES, key="2025", state=KeyState.CURRENT),
        _key(asset=SALES, key="2024", state=KeyState.MISSING),
        _key(asset=DERIVED, key="2025", state=KeyState.MISSING),
    )

    done = budgeted(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        expected={
            SALES: tuple(ExpectedKey(key=year, reads={}) for year in ("2025", "2024")),
            DERIVED: (ExpectedKey(key="2025", reads={SALES: ("2025",)}),),
        },
        holdings=Holdings(
            snapshot={},
            versions=(pending.model_copy(update={"status": VersionStatus.PENDING}),),
            steps=(),
        ),
        # The missing key is estimated as large as its pending neighbour
        budget=WIDE.model_copy(update={"bytes": 5}),
        refreshed=frozenset(),
        waits=NO_WAITS.model_copy(
            update={"pending": frozenset({KeyRef(asset=SALES, key="2025")})}
        ),
        asked=EVERY_KEY,
    )

    assert done.taken == ()
    assert _reasons(keys=done.output.keys)[f"{DERIVED} 2025"] == (
        "not built yet; left for a later run, "
        f"as it waits for {SALES} 2024, which is left too"
    )


def test_keys_with_nothing_to_do_are_never_cut_and_cost_nothing() -> None:
    keys = (
        _key(asset=RAW, key="2026", state=KeyState.UNAVAILABLE),
        _key(asset=RAW, key="2025", state=KeyState.FAILED),
        _key(asset=RAW, key="2024", state=KeyState.CURRENT),
    )
    refs = [KeyRef(asset=RAW, key=each.key) for each in keys]

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=dict.fromkeys(refs, ()),
        pending=frozenset(),
        costs={refs[1]: NOTHING},
        budget=WIDE.model_copy(update={"keys": 1}),
        asked=EVERY_KEY,
    )

    assert done.taken == (refs[1],)
    assert done.output.keys == keys


@pytest.mark.parametrize(
    "line",
    [
        {"keys": -1},
        {"bytes": -1},
        {"duration": timedelta(seconds=-1)},
        {"spend_gbp": -0.01},
        {"spend_gbp": float("inf")},
    ],
)
def test_a_budget_is_never_negative_nor_endless(line: dict[str, object]) -> None:
    with pytest.raises(ValidationError) as raised:
        Budget.model_validate({**WIDE.model_dump(), **line})

    assert next(iter(line)) in str(raised.value)


def test_a_key_the_run_leaves_alone_costs_nothing_and_says_why() -> None:
    def failed(*, key: str) -> StepRow:
        return step_row(
            run=FIRST,
            action=StepAction.FETCH,
            asset=RAW,
            key=key,
            outcome=StepOutcome.FAILED,
        ).model_copy(update={"started_at": PLANNED_AT, "ended_at": PLANNED_AT})

    keys = (
        _key(asset=RAW, key="2025", state=KeyState.FAILED),
        _key(asset=RAW, key="2024", state=KeyState.FAILED),
        _key(asset=SALES, key="2025", state=KeyState.MISSING),
        _key(asset=SALES, key="2024", state=KeyState.MISSING),
        _key(asset=SALES, key="2023", state=KeyState.STALE),
    )

    done = budgeted(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        expected={
            RAW: tuple(ExpectedKey(key=year, reads={}) for year in ("2025", "2024")),
            SALES: tuple(
                ExpectedKey(key=year, reads={RAW: (year,)} if year != "2023" else {})
                for year in ("2025", "2024", "2023")
            ),
        },
        holdings=Holdings(
            # Readers see something under raw 2024 and sales 2023 only
            snapshot={
                KeyRef(asset=RAW, key="2024"): synthetic_content(label="raw"),
                KeyRef(asset=SALES, key="2023"): synthetic_content(label="sales"),
            },
            versions=(),
            steps=(failed(key="2025"), failed(key="2024")),
        ),
        # Room for one key, which none of those left alone takes
        budget=WIDE.model_copy(update={"keys": 1}),
        refreshed=frozenset(),
        waits=NO_WAITS,
        asked=EVERY_KEY,
    )

    assert done.taken == (KeyRef(asset=SALES, key="2024"),)
    assert _reasons(keys=done.output.keys) == {
        f"{RAW} 2025": "not built yet; left for a later run, waiting out its"
        " backoff until 2026-12-15T10:00:00+00:00",
        f"{RAW} 2024": "not built yet; left for a later run, waiting out its"
        " backoff until 2026-12-15T10:00:00+00:00",
        f"{SALES} 2025": "not built yet; left for a later run,"
        f" as it reads {RAW} 2025, which is left too",
        f"{SALES} 2024": "not built yet",
        f"{SALES} 2023": "not built yet; left for a later run, past the run's key"
        " budget",
    }


def test_keys_refreshed_by_new_data_upstream_move_alone() -> None:
    # The same keys as an asset being rebuilt, but refreshed: what reads the
    # newer key waits only for what it reads, as no logic changed
    keys = (
        _key(asset=SALES, key="2025", state=KeyState.STALE),
        _key(asset=SALES, key="2024", state=KeyState.STALE),
        _key(asset=DERIVED, key="2025", state=KeyState.STALE),
        _key(asset=DERIVED, key="2024", state=KeyState.STALE),
    )
    refs = _refs(keys=keys)

    done = cut(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        alone={},
        refreshed=frozenset(refs),
        rebuilt=frozenset(),
        withheld=frozenset(),
        reads=_by_year(keys=keys),
        pending=frozenset(),
        costs={
            **dict.fromkeys(refs, NOTHING),
            refs[1]: Cost(bytes=WIDE.bytes + 1, duration=None, spend_gbp=None),
        },
        budget=WIDE,
        asked=EVERY_KEY,
    )

    assert done.taken == (refs[0], refs[2])


def test_a_refreshed_key_is_worked_unless_waiting_out_its_backoff() -> None:
    def failed(*, key: str) -> StepRow:
        return step_row(
            run=FIRST,
            action=StepAction.FETCH,
            asset=RAW,
            key=key,
            outcome=StepOutcome.FAILED,
        ).model_copy(update={"started_at": PLANNED_AT, "ended_at": PLANNED_AT})

    keys = (
        _key(asset=RAW, key="2025", state=KeyState.STALE),
        _key(asset=RAW, key="2024", state=KeyState.STALE),
        _key(asset=SALES, key="2025", state=KeyState.STALE),
        _key(asset=SALES, key="2024", state=KeyState.FAILED),
        _key(asset=SALES, key="2023", state=KeyState.STALE),
    )
    refs = _refs(keys=keys)

    done = budgeted(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        expected={
            RAW: tuple(ExpectedKey(key=year, reads={}) for year in ("2025", "2024")),
            SALES: tuple(
                ExpectedKey(key=year, reads={RAW: (year,)} if year != "2023" else {})
                for year in ("2025", "2024", "2023")
            ),
        },
        holdings=Holdings(
            snapshot=dict.fromkeys(refs, synthetic_content(label="held")),
            versions=(),
            # A day ago, so past its backoff
            steps=(
                failed(key="2025"),
                step_row(
                    run=FIRST,
                    action=StepAction.BUILD,
                    asset=SALES,
                    key="2024",
                    outcome=StepOutcome.FAILED,
                ),
            ),
        ),
        budget=WIDE,
        # All but the last, whose code changed, so it is rebuilt to be compared
        refreshed=frozenset(refs[:4]),
        waits=Awaiting(
            rebuilt=frozenset(refs[4:]),
            withheld=frozenset(),
            behind={},
            trusted={},
            pending=frozenset(),
        ),
        asked=EVERY_KEY,
    )

    # What is refreshed by raw left alone waits for it: built from what readers
    # see of it, it would come out as readers see it, and build nothing
    assert done.taken == (refs[1], refs[3], refs[4])
    assert done.unpublished == {refs[4]}
    assert _reasons(keys=done.output.keys) == {
        f"{RAW} 2025": "not built yet; left for a later run, waiting out its"
        " backoff until 2026-12-15T10:00:00+00:00",
        f"{RAW} 2024": "not built yet",
        f"{SALES} 2025": f"not built yet; left for a later run, as it reads {RAW}"
        " 2025, which is left too",
        f"{SALES} 2024": "not built yet",
        f"{SALES} 2023": "not built yet; rebuilt unpublished, to be compared with"
        " what readers see",
    }


def _chain_expected(*, years: tuple[str, ...]) -> dict[str, tuple[ExpectedKey, ...]]:
    above = {SALES: RAW, DERIVED: SALES}
    return {
        asset: tuple(
            ExpectedKey(
                key=year, reads={above[asset]: (year,)} if asset in above else {}
            )
            for year in years
        )
        for asset in (RAW, SALES, DERIVED)
    }


def test_a_filtered_plan_takes_the_keys_asked_for_with_what_they_wait_for() -> None:
    years = ("2025", "2024", "2023")

    done = budgeted(
        plan=PlanOutput(
            planned_at=PLANNED_AT, keys=_chain(years=years, state=KeyState.MISSING)
        ),
        expected=_chain_expected(years=years),
        holdings=Holdings(snapshot={}, versions=(), steps=()),
        budget=WIDE,
        refreshed=frozenset(),
        waits=NO_WAITS,
        asked=KeyFilter(assets=frozenset({SALES}), first="2024", last="2024"),
    )

    # Not what reads it, nor any other year
    assert done.taken == (
        KeyRef(asset=RAW, key="2024"),
        KeyRef(asset=SALES, key="2024"),
    )
    reasons = _reasons(keys=done.output.keys)
    assert reasons[f"{RAW} 2024"] == reasons[f"{SALES} 2024"] == "not built yet"
    assert reasons[f"{DERIVED} 2024"] == "not built yet; left out, as not asked for"
    assert reasons[f"{SALES} 2025"] == "not built yet; left out, as not asked for"
    assert reasons[f"{RAW} 2023"] == "not built yet; left out, as not asked for"


def test_a_key_asked_for_is_cut_to_the_budget_with_what_it_waits_for() -> None:
    years = ("2025", "2024")

    done = budgeted(
        plan=PlanOutput(
            planned_at=PLANNED_AT, keys=_chain(years=years, state=KeyState.MISSING)
        ),
        expected=_chain_expected(years=years),
        holdings=Holdings(snapshot={}, versions=(), steps=()),
        budget=WIDE.model_copy(update={"keys": 2}),
        refreshed=frozenset(),
        waits=NO_WAITS,
        asked=KeyFilter(assets=frozenset({DERIVED}), first=None, last=None),
    )

    assert done.taken == ()
    reasons = _reasons(keys=done.output.keys)
    assert reasons[f"{DERIVED} 2025"] == (
        "not built yet; left for a later run,"
        " past the run's key budget with what it waits for"
    )
    # Asked for with the key that waits for them, so held back with it
    for year in years:
        held = (
            f"not built yet; left for a later run with {DERIVED} {year},"
            " which waits for it"
        )
        assert reasons[f"{RAW} {year}"] == reasons[f"{SALES} {year}"] == held


def test_what_a_key_asked_for_waits_for_is_held_with_it_when_it_waits() -> None:
    failed = step_row(
        run=FIRST,
        action=StepAction.FETCH,
        asset=RAW,
        key="2025",
        outcome=StepOutcome.FAILED,
    ).model_copy(update={"started_at": PLANNED_AT, "ended_at": PLANNED_AT})
    keys = (
        _key(asset=RAW, key="2025", state=KeyState.FAILED),
        _key(asset=SALES, key="2025", state=KeyState.MISSING),
        _key(asset=DERIVED, key="2025", state=KeyState.MISSING),
    )

    done = budgeted(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        expected=_chain_expected(years=("2025",)),
        holdings=Holdings(snapshot={}, versions=(), steps=(failed,)),
        budget=WIDE,
        refreshed=frozenset(),
        waits=NO_WAITS,
        asked=KeyFilter(assets=frozenset({DERIVED}), first=None, last=None),
    )

    assert done.taken == ()
    assert _reasons(keys=done.output.keys)[f"{SALES} 2025"] == (
        f"not built yet; left for a later run with {DERIVED} 2025, which waits for it"
    )


def test_a_key_asked_for_waits_out_the_backoff_of_what_it_reads() -> None:
    failed = step_row(
        run=FIRST,
        action=StepAction.FETCH,
        asset=RAW,
        key="2025",
        outcome=StepOutcome.FAILED,
    ).model_copy(update={"started_at": PLANNED_AT, "ended_at": PLANNED_AT})
    keys = (
        _key(asset=RAW, key="2025", state=KeyState.FAILED),
        _key(asset=SALES, key="2025", state=KeyState.MISSING),
    )

    done = budgeted(
        plan=PlanOutput(planned_at=PLANNED_AT, keys=keys),
        expected={
            RAW: (ExpectedKey(key="2025", reads={}),),
            SALES: (ExpectedKey(key="2025", reads={RAW: ("2025",)}),),
        },
        holdings=Holdings(snapshot={}, versions=(), steps=(failed,)),
        budget=WIDE,
        refreshed=frozenset(),
        waits=NO_WAITS,
        asked=KeyFilter(assets=frozenset({SALES}), first=None, last=None),
    )

    assert done.taken == ()
    assert _reasons(keys=done.output.keys)[f"{SALES} 2025"] == (
        f"not built yet; left for a later run, as it reads {RAW} 2025,"
        " which is left too"
    )
