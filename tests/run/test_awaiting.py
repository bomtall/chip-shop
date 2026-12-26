from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.data_id import data_id
from fryer.core.declaration import ProofKind, ProofLevel
from fryer.core.keys import ExpectedKey
from fryer.run.awaiting import Awaiting, awaiting
from fryer.run.budget import budgeted
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import KeyState, PlannedKey, PlanOutput
from fryer.run.planner import AssetHashes, Holdings, data_id_parts
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionRow, VersionStatus
from tests.run.test_budget import WIDE
from tests.run.test_estimates import synthetic_content, version_row
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from fryer.core.ids import ContentHash

RAW = "raw.example.sales"
SALES = "example.sales"
DERIVED = "derived.sales_by_region"
PLANNED_AT = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
HASHES = AssetHashes(
    code_hash=synthetic_hash(label="code"),
    config_hash=synthetic_hash(label="config"),
    environment_hash=synthetic_hash(label="environment"),
)
EXPECTED = {
    RAW: (ExpectedKey(key="2024", reads={}),),
    SALES: (ExpectedKey(key="2024", reads={RAW: ("2024",)}),),
    DERIVED: (ExpectedKey(key="2024", reads={SALES: ("2024",)}),),
}
RAW_2024 = KeyRef(asset=RAW, key="2024")
SALES_2024 = KeyRef(asset=SALES, key="2024")
DERIVED_2024 = KeyRef(asset=DERIVED, key="2024")
NOTHING = Awaiting(
    rebuilt=frozenset(),
    withheld=frozenset(),
    behind={},
    trusted={},
    pending=frozenset(),
)


def _plan(*, states: dict[KeyRef, KeyState]) -> PlanOutput:
    return PlanOutput(
        planned_at=PLANNED_AT,
        keys=tuple(
            PlannedKey(
                asset=ref.asset,
                key=ref.key,
                state=state,
                reason="data id changed",
                estimated_bytes=None,
            )
            for ref, state in states.items()
        ),
    )


def _seen(*refs: KeyRef) -> dict[KeyRef, ContentHash]:
    return {ref: synthetic_content(label=f"{ref.asset} {ref.key}") for ref in refs}


def test_a_change_of_logic_is_rebuilt_and_what_reads_it_waits() -> None:
    snapshot = _seen(RAW_2024, SALES_2024, DERIVED_2024)

    found = awaiting(
        plan=_plan(
            states={
                RAW_2024: KeyState.CURRENT,
                SALES_2024: KeyState.STALE,
                DERIVED_2024: KeyState.STALE,
            }
        ),
        expected=EXPECTED,
        hashes={SALES: HASHES, DERIVED: HASHES},
        holdings=Holdings(snapshot=snapshot, versions=(), steps=()),
        refreshed=frozenset(),
        proofs={},
    )

    assert found == Awaiting(
        rebuilt=frozenset({SALES_2024}),
        withheld=frozenset(),
        behind={DERIVED_2024: SALES_2024},
        trusted={},
        pending=frozenset(),
    )


def test_a_rebuild_recorded_pending_to_other_content_still_waits() -> None:
    snapshot = _seen(RAW_2024, SALES_2024, DERIVED_2024)
    now = data_id(
        parts=data_id_parts(reads={RAW: ("2024",)}, hashes=HASHES, snapshot=snapshot)
    )
    pending = version_row(
        key="2024", content=synthetic_content(label="rebuilt"), size=1
    ).model_copy(update={"data_id": now, "status": VersionStatus.PENDING})

    found = awaiting(
        plan=_plan(
            states={
                RAW_2024: KeyState.CURRENT,
                SALES_2024: KeyState.CURRENT,
                DERIVED_2024: KeyState.STALE,
            }
        ),
        expected=EXPECTED,
        hashes={SALES: HASHES, DERIVED: HASHES},
        holdings=Holdings(snapshot=snapshot, versions=(pending,), steps=()),
        # What reads it is the same code on other data, but that data waits
        refreshed=frozenset({DERIVED_2024}),
        proofs={},
    )

    assert found.rebuilt == {SALES_2024}
    assert found.behind == {DERIVED_2024: SALES_2024}


def test_a_refresh_or_a_rebuild_to_what_readers_see_waits_for_nothing() -> None:
    snapshot = _seen(RAW_2024, SALES_2024)
    now = data_id(
        parts=data_id_parts(reads={RAW: ("2024",)}, hashes=HASHES, snapshot=snapshot)
    )
    identical = version_row(
        key="2024", content=snapshot[SALES_2024], size=1
    ).model_copy(update={"data_id": now, "status": VersionStatus.PENDING})

    found = awaiting(
        plan=_plan(
            states={
                RAW_2024: KeyState.CURRENT,
                SALES_2024: KeyState.CURRENT,
                DERIVED_2024: KeyState.MISSING,
            }
        ),
        expected=EXPECTED,
        hashes={SALES: HASHES, DERIVED: HASHES},
        holdings=Holdings(snapshot=snapshot, versions=(identical,), steps=()),
        refreshed=frozenset(),
        proofs={},
    )

    assert found == NOTHING.model_copy(update={"pending": frozenset({SALES_2024})})


def test_a_refreshed_key_reading_what_readers_do_not_see_waits_for_nothing() -> None:
    found = awaiting(
        plan=_plan(
            states={
                RAW_2024: KeyState.MISSING,
                SALES_2024: KeyState.STALE,
                DERIVED_2024: KeyState.STALE,
            }
        ),
        expected=EXPECTED,
        hashes={SALES: HASHES, DERIVED: HASHES},
        holdings=Holdings(
            snapshot=_seen(SALES_2024, DERIVED_2024), versions=(), steps=()
        ),
        refreshed=frozenset({SALES_2024, DERIVED_2024}),
        proofs={},
    )

    assert found == NOTHING


NEW_YEAR = {
    RAW: (ExpectedKey(key="2025", reads={}), ExpectedKey(key="2024", reads={})),
    SALES: (
        ExpectedKey(key="2025", reads={RAW: ("2025",)}),
        ExpectedKey(key="2024", reads={RAW: ("2024",)}),
    ),
}
SALES_2025 = KeyRef(asset=SALES, key="2025")


@pytest.mark.parametrize(
    ("built_as_now", "withheld"), [(False, {SALES_2025}), (True, set())]
)
def test_a_new_key_of_an_asset_whose_logic_changed_is_withheld(
    *, built_as_now: bool, withheld: set[KeyRef]
) -> None:
    raw_2025 = KeyRef(asset=RAW, key="2025")
    snapshot = _seen(raw_2025, RAW_2024, SALES_2024)
    # Readers see 2024 as the asset is built now, or as built by other config
    published = version_row(key="2024", content=snapshot[SALES_2024], size=1)
    if not built_as_now:
        published = published.model_copy(
            update={"config_hash": synthetic_hash(label="old config")}
        )
    built_before = version_row(
        key="2025", content=synthetic_content(label="withheld"), size=1
    ).model_copy(
        update={
            "status": VersionStatus.PENDING,
            "data_id": data_id(
                parts=data_id_parts(
                    reads={RAW: ("2025",)}, hashes=HASHES, snapshot=snapshot
                )
            ),
        }
    )

    found = awaiting(
        plan=_plan(
            states={
                raw_2025: KeyState.CURRENT,
                RAW_2024: KeyState.CURRENT,
                SALES_2025: KeyState.MISSING,
                SALES_2024: KeyState.CURRENT if built_as_now else KeyState.STALE,
            }
        ),
        expected=NEW_YEAR,
        hashes={SALES: HASHES},
        holdings=Holdings(
            snapshot=snapshot, versions=(published, built_before), steps=()
        ),
        refreshed=frozenset(),
        proofs={},
    )

    assert found.withheld == withheld
    assert found.rebuilt == (set() if built_as_now else {SALES_2024})
    # A version built before waits with the rest of the asset only while its
    # logic changed; then the planner has it taken up and published
    assert found.pending == withheld


def test_a_pending_version_a_later_change_superseded_moves_nothing() -> None:
    snapshot = _seen(RAW_2024, SALES_2024, DERIVED_2024)
    now = data_id(
        parts=data_id_parts(reads={RAW: ("2024",)}, hashes=HASHES, snapshot=snapshot)
    )
    pending = version_row(
        key="2024", content=synthetic_content(label="rebuilt"), size=1
    ).model_copy(update={"status": VersionStatus.PENDING})
    versions = (
        pending.model_copy(update={"data_id": now}),
        # Under a data id neither key has now
        pending.model_copy(update={"asset": DERIVED}),
        # Raw has no data id of its own to be superseded by
        pending.model_copy(update={"asset": RAW}),
    )

    found = awaiting(
        plan=_plan(
            states={
                RAW_2024: KeyState.CURRENT,
                SALES_2024: KeyState.CURRENT,
                DERIVED_2024: KeyState.CURRENT,
            }
        ),
        expected=EXPECTED,
        hashes={SALES: HASHES, DERIVED: HASHES},
        holdings=Holdings(snapshot=snapshot, versions=versions, steps=()),
        refreshed=frozenset(),
        proofs={},
    )

    assert found.pending == {SALES_2024, RAW_2024}


def test_what_waits_for_promotion_is_left_as_readers_see_it_and_says_so() -> None:
    snapshot = _seen(RAW_2024, SALES_2024, DERIVED_2024)
    states = {
        RAW_2024: KeyState.CURRENT,
        SALES_2024: KeyState.STALE,
        DERIVED_2024: KeyState.STALE,
    }

    done = budgeted(
        plan=_plan(states=states),
        expected=EXPECTED,
        holdings=Holdings(snapshot=snapshot, versions=(), steps=()),
        budget=WIDE,
        refreshed=frozenset(),
        waits=NOTHING.model_copy(
            update={
                "rebuilt": frozenset({SALES_2024}),
                "behind": {DERIVED_2024: SALES_2024},
            }
        ),
        asked=EVERY_KEY,
    )

    assert done.taken == (SALES_2024,)
    assert done.unpublished == {SALES_2024}
    assert done.output.keys[2].reason == (
        f"data id changed; left as readers see it, as it reads {SALES} 2024,"
        " which waits for promotion"
    )


@pytest.mark.parametrize(
    ("level", "why"),
    [
        pytest.param(
            ProofLevel(kind=ProofKind.EXAMPLES, keys=None),
            "proof level, examples, trusts its examples, so it is aliased with no"
            " rebuild",
            id="examples",
        ),
        pytest.param(
            ProofLevel(kind=ProofKind.KEYS, keys=1),
            "proof level, keys:1, rebuilds other keys, and it is aliased if they"
            " come out as readers see them",
            id="keys",
        ),
    ],
)
def test_a_key_its_proof_level_does_not_rebuild_is_left_and_so_is_what_reads_it(
    level: ProofLevel, why: str
) -> None:
    # Trusted under examples, which rebuilds no key; the plan says why for
    # either level
    snapshot = _seen(RAW_2024, SALES_2024, DERIVED_2024)
    states = {
        RAW_2024: KeyState.CURRENT,
        SALES_2024: KeyState.STALE,
        DERIVED_2024: KeyState.STALE,
    }

    found = _trusting(snapshot=snapshot, states=states, refreshed=frozenset())

    assert found == Awaiting(
        rebuilt=frozenset(),
        withheld=frozenset(),
        behind={DERIVED_2024: SALES_2024},
        trusted={SALES_2024: ProofLevel(kind=ProofKind.EXAMPLES, keys=None)},
        pending=frozenset(),
    )

    done = budgeted(
        plan=_plan(states=states),
        expected=EXPECTED,
        holdings=Holdings(
            snapshot=snapshot, versions=_built_before(snapshot=snapshot), steps=()
        ),
        budget=WIDE,
        refreshed=frozenset(),
        waits=found.model_copy(update={"trusted": {SALES_2024: level}}),
        asked=EVERY_KEY,
    )

    assert done.taken == ()
    assert done.output.keys[1].reason == (
        f"data id changed; left as readers see it, as its asset's {why}"
    )


def test_a_key_reading_raw_this_run_refetches_is_rebuilt_not_trusted() -> None:
    # Aliased, it would be said to be built from raw it never read
    snapshot = _seen(RAW_2024, SALES_2024, DERIVED_2024)
    states = {
        RAW_2024: KeyState.STALE,
        SALES_2024: KeyState.STALE,
        DERIVED_2024: KeyState.STALE,
    }

    found = _trusting(snapshot=snapshot, states=states, refreshed=frozenset({RAW_2024}))

    assert found == Awaiting(
        rebuilt=frozenset({SALES_2024}),
        withheld=frozenset(),
        behind={DERIVED_2024: SALES_2024},
        trusted={},
        pending=frozenset(),
    )


def _built_before(*, snapshot: dict[KeyRef, ContentHash]) -> tuple[VersionRow, ...]:
    # What readers see of sales, built by other code from the raw they see
    return (
        version_row(key="2024", content=snapshot[SALES_2024], size=1).model_copy(
            update={
                "code_hash": synthetic_hash(label="old code"),
                "inputs_hash": data_id_parts(
                    reads={RAW: ("2024",)}, hashes=HASHES, snapshot=snapshot
                ).inputs_hash,
            }
        ),
    )


def _trusting(
    *,
    snapshot: dict[KeyRef, ContentHash],
    states: dict[KeyRef, KeyState],
    refreshed: frozenset[KeyRef],
) -> Awaiting:
    return awaiting(
        plan=_plan(states=states),
        expected=EXPECTED,
        hashes={SALES: HASHES, DERIVED: HASHES},
        holdings=Holdings(
            snapshot=snapshot, versions=_built_before(snapshot=snapshot), steps=()
        ),
        refreshed=refreshed,
        proofs={SALES: ProofLevel(kind=ProofKind.EXAMPLES, keys=None)},
    )
