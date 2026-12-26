from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.core.data_id import DataIdParts, data_id, inputs_hash
from fryer.core.ids import ContentHash
from fryer.core.keys import ALL_KEY, ExpectedKey
from fryer.run.budget import Budget, budgeted
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import KeyState
from fryer.run.planner import AssetHashes, Holdings, PlanError, plan
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    StepAction,
    StepOutcome,
    VersionRow,
    VersionStatus,
)
from tests.run.test_attempts import ERROR, FIRST, SECOND, step_row
from tests.run.test_budget import NO_WAITS
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName, Key
    from fryer.run.output import PlanOutput

RAW = "raw.example.sales"
SALES = "example.sales"
SUMMARY = "derived.sales_summary"
PLANNED_AT = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
YEARS = ("2024", "2025")
BYTES = 1_000


def _expected(*, years: tuple[str, ...]) -> dict[AssetName, tuple[ExpectedKey, ...]]:
    # A raw asset, its table by the same keys, and a summary of every year
    return {
        RAW: tuple(ExpectedKey(key=year, reads={}) for year in years),
        SALES: tuple(ExpectedKey(key=year, reads={RAW: (year,)}) for year in years),
        SUMMARY: (ExpectedKey(key=ALL_KEY, reads={SALES: years}),),
    }


def _hashes(*, label: str) -> AssetHashes:
    return AssetHashes(
        code_hash=synthetic_hash(label=f"code {label}"),
        config_hash=synthetic_hash(label=f"config {label}"),
        environment_hash=synthetic_hash(label="environment"),
    )


HASHES = {SALES: _hashes(label=SALES), SUMMARY: _hashes(label=SUMMARY)}


def _content(*, ref: KeyRef, label: str) -> ContentHash:
    return ContentHash(synthetic_hash(label=f"{label} {ref.asset} {ref.key}"))


def _parts(
    *,
    hashes: AssetHashes,
    reads: Mapping[AssetName, tuple[Key, ...]],
    snapshot: Mapping[KeyRef, ContentHash],
) -> DataIdParts:
    return DataIdParts(
        **hashes.model_dump(),
        inputs_hash=inputs_hash(
            inputs={
                asset: {key: snapshot[KeyRef(asset=asset, key=key)] for key in keys}
                for asset, keys in reads.items()
            }
        ),
    )


def _version(
    *, ref: KeyRef, parts: DataIdParts, content: ContentHash, status: VersionStatus
) -> VersionRow:
    return VersionRow(
        run=FIRST,
        asset=ref.asset,
        key=ref.key,
        content_hash=content,
        data_id=data_id(parts=parts),
        **parts.model_dump(),
        bytes=BYTES,
        status=status,
    )


def _built(*, years: tuple[str, ...]) -> Holdings:
    return _holdings(years=years, hashes=HASHES, fetched="built", label="built")


def _holdings(
    *,
    years: tuple[str, ...],
    hashes: Mapping[AssetName, AssetHashes],
    fetched: str,
    label: str,
) -> Holdings:
    # Every key fetched or built, published, and recorded under these hashes
    snapshot: dict[KeyRef, ContentHash] = {}
    versions: list[VersionRow] = []
    for asset, keys in _expected(years=years).items():
        for each in keys:
            ref = KeyRef(asset=asset, key=each.key)
            snapshot[ref] = _content(
                ref=ref, label=label if asset in hashes else fetched
            )
            if asset in hashes:
                parts = _parts(
                    hashes=hashes[asset], reads=each.reads, snapshot=snapshot
                )
                versions.append(
                    _version(
                        ref=ref,
                        parts=parts,
                        content=snapshot[ref],
                        status=VersionStatus.PUBLISHED,
                    )
                )
    return Holdings(snapshot=snapshot, versions=tuple(versions), steps=())


def _plan(
    *,
    years: tuple[str, ...],
    hashes: Mapping[AssetName, AssetHashes],
    holdings: Holdings,
    unoffered: frozenset[KeyRef],
) -> PlanOutput:
    return plan(
        planned_at=PLANNED_AT,
        expected=_expected(years=years),
        hashes=hashes,
        holdings=holdings,
        unoffered=unoffered,
        changed={},
    )


def _states(*, output: PlanOutput) -> dict[tuple[str, str], tuple[KeyState, str]]:
    return {(each.asset, each.key): (each.state, each.reason) for each in output.keys}


def _without(*, holdings: Holdings, refs: set[KeyRef]) -> Holdings:
    snapshot = dict(holdings.snapshot)
    for ref in refs:
        del snapshot[ref]
    return holdings.model_copy(update={"snapshot": snapshot})


def test_a_new_dataset_is_every_key_missing() -> None:
    output = _plan(
        years=YEARS,
        hashes=HASHES,
        holdings=Holdings(snapshot={}, versions=(), steps=()),
        unoffered=frozenset(),
    )

    assert output.planned_at == PLANNED_AT
    assert _states(output=output) == {
        (RAW, "2024"): (KeyState.MISSING, "not fetched yet"),
        (RAW, "2025"): (KeyState.MISSING, "not fetched yet"),
        (SALES, "2024"): (KeyState.MISSING, "not built yet"),
        (SALES, "2025"): (KeyState.MISSING, "not built yet"),
        (SUMMARY, ALL_KEY): (KeyState.MISSING, "not built yet"),
    }
    assert {each.estimated_bytes for each in output.keys} == {None}


def test_everything_built_is_current_upstream_first_and_newest_first() -> None:
    output = _plan(
        years=YEARS, hashes=HASHES, holdings=_built(years=YEARS), unoffered=frozenset()
    )

    assert [(each.asset, each.key, each.state) for each in output.keys] == [
        (RAW, "2025", KeyState.CURRENT),
        (RAW, "2024", KeyState.CURRENT),
        (SALES, "2025", KeyState.CURRENT),
        (SALES, "2024", KeyState.CURRENT),
        (SUMMARY, ALL_KEY, KeyState.CURRENT),
    ]
    assert output.keys[0].reason == "fetched"
    assert output.keys[-1].reason == "data id matches"


CHANGED = {
    **HASHES,
    SALES: HASHES[SALES].model_copy(
        update={"code_hash": synthetic_hash(label="new code")}
    ),
}


def test_a_code_change_stales_the_asset_and_what_reads_it() -> None:
    holdings = _built(years=YEARS)
    # An older version of other content, a different size from what readers see
    older = holdings.versions[0].model_copy(
        update={
            "content_hash": _content(ref=KeyRef(asset=SALES, key="2024"), label="old"),
            "bytes": 5 * BYTES,
        }
    )

    output = _plan(
        years=YEARS,
        hashes=CHANGED,
        holdings=holdings.model_copy(update={"versions": (older, *holdings.versions)}),
        unoffered=frozenset(),
    )

    states = _states(output=output)
    assert states[SALES, "2024"] == (KeyState.STALE, "code changed")
    assert states[SALES, "2025"] == (KeyState.STALE, "code changed")
    # Whether the summary changes is known only once the sales are rebuilt
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.STALE,
        "reads example.sales 2024, which is stale and built first",
    )
    assert output.keys[2].estimated_bytes == BYTES


def test_one_run_through_the_plan_leaves_nothing_for_the_next() -> None:
    before = _built(years=YEARS)
    first = _plan(years=YEARS, hashes=CHANGED, holdings=before, unoffered=frozenset())
    # The run builds what the plan says, to new content, and publishes it
    built = {
        KeyRef(asset=each.asset, key=each.key)
        for each in first.keys
        if each.state != KeyState.CURRENT
    }
    rebuilt = _holdings(years=YEARS, hashes=CHANGED, fetched="built", label="rebuilt")
    after = Holdings(
        snapshot={
            ref: (rebuilt if ref in built else before).snapshot[ref]
            for ref in before.snapshot
        },
        versions=(
            *before.versions,
            *(
                version
                for version in rebuilt.versions
                if KeyRef(asset=version.asset, key=version.key) in built
            ),
        ),
        steps=(),
    )

    second = _plan(years=YEARS, hashes=CHANGED, holdings=after, unoffered=frozenset())

    assert {each.state for each in second.keys} == {KeyState.CURRENT}


def test_a_stale_key_names_every_part_that_changed() -> None:
    changed = {**HASHES, SUMMARY: _hashes(label="new")}
    holdings = _built(years=YEARS)
    raw = KeyRef(asset=RAW, key="2025")
    # A revised file, fetched and published, rebuilds its table key
    revised = {**holdings.snapshot, raw: _content(ref=raw, label="revised")}

    output = _plan(
        years=YEARS,
        hashes=changed,
        holdings=holdings.model_copy(update={"snapshot": revised}),
        unoffered=frozenset(),
    )

    states = _states(output=output)
    assert states[SALES, "2024"] == (KeyState.CURRENT, "data id matches")
    assert states[SALES, "2025"] == (KeyState.STALE, "inputs changed")
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.STALE,
        "reads example.sales 2025, which is stale and built first",
    )
    unrevised = _states(
        output=_plan(
            years=YEARS, hashes=changed, holdings=holdings, unoffered=frozenset()
        )
    )
    assert unrevised[SUMMARY, ALL_KEY] == (KeyState.STALE, "code, config changed")


def test_a_new_key_is_missing_and_stales_what_reads_every_key() -> None:
    years = (*YEARS, "2026", "2027")

    states = _states(
        output=_plan(
            years=years,
            hashes=HASHES,
            holdings=_built(years=YEARS),
            unoffered=frozenset(),
        )
    )

    assert states[RAW, "2026"] == (KeyState.MISSING, "not fetched yet")
    assert states[SALES, "2026"] == (KeyState.MISSING, "not built yet")
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.STALE,
        "reads example.sales 2026, which is not built yet",
    )


def test_a_key_the_source_does_not_offer_is_unavailable_downstream_too() -> None:
    years = (*YEARS, "2026", "2027")
    raw = KeyRef(asset=RAW, key="2026")
    later = KeyRef(asset=RAW, key="2027")
    # It was tried and not found, which is no failure while the source lacks it
    failed = step_row(
        run=SECOND,
        action=StepAction.FETCH,
        asset=RAW,
        key="2026",
        outcome=StepOutcome.FAILED,
    )
    holdings = _built(years=YEARS).model_copy(update={"steps": (failed,)})

    states = _states(
        output=_plan(
            years=years,
            hashes=HASHES,
            holdings=holdings,
            unoffered=frozenset({raw, later}),
        )
    )

    assert states[RAW, "2026"] == (
        KeyState.UNAVAILABLE,
        "the source does not offer it yet",
    )
    assert states[SALES, "2026"] == (
        KeyState.UNAVAILABLE,
        "reads raw.example.sales 2026, which is unavailable",
    )
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.UNAVAILABLE,
        "reads example.sales 2026, which is unavailable",
    )
    assert states[SALES, "2024"] == (KeyState.CURRENT, "data id matches")


def test_raw_already_held_stays_current_when_the_source_withdraws_it() -> None:
    raw = KeyRef(asset=RAW, key="2024")

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=_built(years=YEARS),
            unoffered=frozenset({raw}),
        )
    )

    assert set(states.values()) == {
        (KeyState.CURRENT, "fetched"),
        (KeyState.CURRENT, "data id matches"),
    }


def test_a_failed_or_held_last_attempt_is_failed() -> None:
    fetch = step_row(
        run=SECOND,
        action=StepAction.FETCH,
        asset=RAW,
        key="2025",
        outcome=StepOutcome.FAILED,
    )
    held = step_row(
        run=SECOND,
        action=StepAction.VALIDATE,
        asset=SALES,
        key="2024",
        outcome=StepOutcome.HELD,
    )
    unbuilt = {
        KeyRef(asset=RAW, key="2025"),
        KeyRef(asset=SALES, key="2024"),
        KeyRef(asset=SALES, key="2025"),
    }
    holdings = _without(holdings=_built(years=YEARS), refs=unbuilt)

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=holdings.model_copy(update={"steps": (fetch, held)}),
            unoffered=frozenset(),
        )
    )

    assert states[RAW, "2025"] == (
        KeyState.FAILED,
        f"the last attempt, in run {SECOND}, failed: {ERROR}",
    )
    assert states[SALES, "2024"] == (
        KeyState.FAILED,
        f"the last attempt, in run {SECOND}, was held",
    )
    # An input never fetched gives no data id; the run skips it while its input fails
    assert states[SALES, "2025"] == (KeyState.MISSING, "not built yet")


def test_a_key_back_on_a_built_data_id_is_current_despite_a_failure() -> None:
    # A rebuild under new code was held, and the code was then put back
    held = step_row(
        run=SECOND,
        action=StepAction.VALIDATE,
        asset=SALES,
        key="2024",
        outcome=StepOutcome.HELD,
    )
    holdings = _built(years=YEARS).model_copy(update={"steps": (held,)})

    states = _states(
        output=_plan(
            years=YEARS, hashes=HASHES, holdings=holdings, unoffered=frozenset()
        )
    )

    assert states[SALES, "2024"] == (KeyState.CURRENT, "data id matches")


def test_a_pending_version_is_current_until_its_asset_moves() -> None:
    holdings = _built(years=YEARS)
    ref = KeyRef(asset=SALES, key="2025")
    old = _content(ref=ref, label="old")
    pending = holdings.versions[1].model_copy(
        update={
            "content_hash": _content(ref=ref, label="pending"),
            "status": VersionStatus.PENDING,
        }
    )
    older = holdings.versions[1].model_copy(
        update={
            "content_hash": old,
            "data_id": synthetic_hash(label="old data id"),
            "code_hash": synthetic_hash(label="old code"),
        }
    )

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=holdings.model_copy(
                update={
                    "snapshot": {**holdings.snapshot, ref: old},
                    "versions": (holdings.versions[0], pending, older),
                }
            ),
            unoffered=frozenset(),
        )
    )

    assert states[SALES, "2025"] == (
        KeyState.CURRENT,
        "data id matches, waiting for the rest of its asset",
    )
    # What it reads changes once it is published
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.STALE,
        "reads example.sales 2025, which is waiting to be published",
    )


def test_a_new_key_pending_is_taken_up_once_its_asset_no_longer_moves() -> None:
    # Withheld while its asset's logic changed; readers now see every other
    # key of the asset as built by the code of now, so it waits for nothing
    holdings = _built(years=YEARS)
    ref = KeyRef(asset=SALES, key="2025")
    withheld = tuple(
        version.model_copy(update={"status": VersionStatus.PENDING})
        if KeyRef(asset=version.asset, key=version.key) == ref
        else version
        for version in holdings.versions
    )

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=_without(
                holdings=holdings.model_copy(update={"versions": withheld}),
                refs={ref},
            ),
            unoffered=frozenset(),
        )
    )

    assert states[SALES, "2025"] == (
        KeyState.MISSING,
        (
            "data id matches a version not published yet, whose asset no longer"
            " waits for promotion"
        ),
    )


def test_a_version_pending_under_an_old_data_id_is_stale() -> None:
    holdings = _built(years=YEARS)
    ref = KeyRef(asset=SALES, key="2025")
    old = holdings.versions[1].model_copy(
        update={
            "data_id": synthetic_hash(label="old data id"),
            "code_hash": synthetic_hash(label="old code"),
        }
    )
    pending = old.model_copy(
        update={
            "content_hash": _content(ref=ref, label="pending"),
            "status": VersionStatus.PENDING,
        }
    )

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=holdings.model_copy(
                update={"versions": (holdings.versions[0], old, pending)}
            ),
            unoffered=frozenset(),
        )
    )

    assert states[SALES, "2025"] == (KeyState.STALE, "code changed")


@pytest.mark.parametrize(
    ("status", "planned", "summary"),
    [
        (
            VersionStatus.PUBLISHED,
            (KeyState.STALE, "code changed"),
            "reads example.sales 2025, which is stale and built first",
        ),
        (
            VersionStatus.REJECTED,
            (
                KeyState.CURRENT,
                "its data id was rejected by a rollback; waiting for a fix",
            ),
            # Readers keep seeing what they see, so it is judged by its data id
            "inputs changed",
        ),
    ],
)
def test_a_data_id_built_before_counts_only_while_readers_see_it(
    status: VersionStatus, planned: tuple[KeyState, str], summary: str
) -> None:
    holdings = _built(years=YEARS)
    ref = KeyRef(asset=SALES, key="2025")
    # The snapshot moved on to a version from other code, or a rollback withdrew it
    moved = _content(ref=ref, label="moved")
    first = holdings.versions[1].model_copy(update={"status": status})
    later = first.model_copy(
        update={
            "content_hash": moved,
            "data_id": synthetic_hash(label="other data id"),
            "code_hash": synthetic_hash(label="other code"),
            "status": VersionStatus.PUBLISHED,
        }
    )
    snapshot = {**holdings.snapshot, ref: moved}

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=holdings.model_copy(
                update={
                    "snapshot": snapshot,
                    "versions": (
                        holdings.versions[0],
                        first,
                        later,
                        holdings.versions[2],
                    ),
                }
            ),
            unoffered=frozenset(),
        )
    )

    # Built again it would be what a rollback withdrew, so it waits for a fix
    assert states[SALES, "2025"] == planned
    assert states[SUMMARY, ALL_KEY] == (KeyState.STALE, summary)


def test_a_stale_key_with_no_part_to_blame_says_its_data_id_changed() -> None:
    holdings = _built(years=YEARS)
    ref = KeyRef(asset=SALES, key="2025")
    # Two aliases of what readers see, each differing from now in another part
    alias = holdings.versions[1].model_copy(
        update={"code_hash": synthetic_hash(label="aliased code")}
    )
    other = holdings.versions[1].model_copy(
        update={"config_hash": synthetic_hash(label="aliased config")}
    )
    unrecorded = KeyRef(asset=SALES, key="2024")

    output = _plan(
        years=YEARS,
        hashes=HASHES,
        holdings=holdings.model_copy(
            update={
                "versions": (
                    alias.model_copy(update={"data_id": synthetic_hash(label="a")}),
                    other.model_copy(update={"data_id": synthetic_hash(label="b")}),
                    holdings.versions[2],
                )
            }
        ),
        unoffered=frozenset(),
    )

    states = _states(output=output)
    assert states[ref.asset, ref.key] == (KeyState.STALE, "data id changed")
    assert states[unrecorded.asset, unrecorded.key] == (
        KeyState.STALE,
        "data id changed",
    )
    # Held with no version on record, so its size is its neighbour's
    sizes = {each.key: each.estimated_bytes for each in output.keys}
    assert sizes == {"2024": BYTES, "2025": BYTES, ALL_KEY: BYTES}


def test_hashes_must_cover_exactly_the_expected_tables() -> None:
    with pytest.raises(PlanError) as raised:
        _plan(
            years=YEARS,
            hashes={SALES: HASHES[SALES], RAW: HASHES[SALES]},
            holdings=_built(years=YEARS),
            unoffered=frozenset(),
        )

    assert "no hashes for derived.sales_summary" in str(raised.value)
    assert "hashes for raw.example.sales, which is not an expected table" in str(
        raised.value
    )


def test_inputs_must_be_expected_before_what_reads_them() -> None:
    expected = _expected(years=YEARS)

    with pytest.raises(PlanError) as raised:
        plan(
            planned_at=PLANNED_AT,
            expected={SALES: expected[SALES], RAW: expected[RAW]},
            hashes={SALES: HASHES[SALES]},
            holdings=_built(years=YEARS),
            unoffered=frozenset(),
            changed={},
        )

    assert (
        "cannot plan example.sales 2024: it reads raw.example.sales 2024, "
        "which is not expected before it"
    ) in str(raised.value)


def test_only_expected_raw_keys_can_be_unoffered() -> None:
    with pytest.raises(PlanError) as raised:
        _plan(
            years=YEARS,
            hashes=HASHES,
            holdings=_built(years=YEARS),
            unoffered=frozenset(
                {KeyRef(asset=SALES, key="2024"), KeyRef(asset=RAW, key="2026")}
            ),
        )

    assert "not example.sales 2024, raw.example.sales 2026" in str(raised.value)


def test_a_data_id_whose_content_readers_see_is_current_whatever_its_status() -> None:
    holdings = _built(years=YEARS)
    # Withdrawn by a rollback, then published again from other code
    rejected = holdings.versions[1].model_copy(
        update={"status": VersionStatus.REJECTED}
    )
    again = rejected.model_copy(
        update={
            "data_id": synthetic_hash(label="other data id"),
            "code_hash": synthetic_hash(label="other code"),
            "status": VersionStatus.PUBLISHED,
        }
    )

    states = _states(
        output=_plan(
            years=YEARS,
            hashes=HASHES,
            holdings=holdings.model_copy(
                update={"versions": (holdings.versions[0], rejected, again)}
            ),
            unoffered=frozenset(),
        )
    )

    assert states[SALES, "2025"] == (KeyState.CURRENT, "data id matches")


def test_a_plan_is_cut_to_its_budget_newest_first() -> None:
    years = (*YEARS, "2026", "2027")
    fetched = step_row(
        run=FIRST,
        action=StepAction.FETCH,
        asset=RAW,
        key="2025",
        outcome=StepOutcome.SUCCEEDED,
    ).model_copy(update={"bytes_written": 600})
    holdings = _built(years=YEARS).model_copy(update={"steps": (fetched,)})

    expected = _expected(years=years)

    done = budgeted(
        plan=plan(
            planned_at=PLANNED_AT,
            expected=expected,
            hashes=HASHES,
            holdings=holdings,
            unoffered=frozenset(),
            changed={},
        ),
        expected=expected,
        holdings=holdings,
        budget=Budget(
            keys=100, bytes=1_600, duration=timedelta(hours=1), spend_gbp=0.0
        ),
        refreshed=frozenset(),
        waits=NO_WAITS,
        asked=EVERY_KEY,
    )

    # Each new key is estimated from its nearest neighbour on record
    assert [
        (each.key, each.state, each.estimated_bytes) for each in done.output.keys
    ] == [
        ("2027", KeyState.MISSING, 600),
        ("2026", KeyState.MISSING, 600),
        ("2025", KeyState.CURRENT, None),
        ("2024", KeyState.CURRENT, None),
        ("2027", KeyState.MISSING, BYTES),
        ("2026", KeyState.MISSING, BYTES),
        ("2025", KeyState.CURRENT, None),
        ("2024", KeyState.CURRENT, None),
        (ALL_KEY, KeyState.STALE, BYTES),
    ]
    # The newest table key goes with its raw key, before the older raw key
    assert done.taken == (
        KeyRef(asset=RAW, key="2027"),
        KeyRef(asset=SALES, key="2027"),
    )
    states = _states(output=done.output)
    assert states[RAW, "2026"] == (
        KeyState.MISSING,
        "not fetched yet; left for a later run, past the run's byte budget",
    )
    assert states[SALES, "2026"] == (
        KeyState.MISSING,
        (
            "not built yet; left for a later run,"
            " as it reads raw.example.sales 2026, which is left too"
        ),
    )
    # A stale key is taken only with every key it reads that is built first
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.STALE,
        (
            "reads example.sales 2026, which is not built yet; left for a later"
            " run, past the run's byte budget with what it waits for"
        ),
    )


def test_raw_whose_source_changed_is_stale_and_so_is_what_reads_it() -> None:
    raw = KeyRef(asset=RAW, key="2025")
    why = "the source changed since run synthetic-run-1 fetched it: its ETag changed"

    states = _states(
        output=plan(
            planned_at=PLANNED_AT,
            expected=_expected(years=YEARS),
            hashes=HASHES,
            holdings=_built(years=YEARS),
            unoffered=frozenset(),
            changed={raw: why},
        )
    )

    assert states[RAW, "2025"] == (KeyState.STALE, why)
    assert states[SALES, "2025"] == (
        KeyState.STALE,
        "reads raw.example.sales 2025, which is stale and built first",
    )
    assert states[SUMMARY, ALL_KEY] == (
        KeyState.STALE,
        "reads example.sales 2025, which is stale and built first",
    )
    # Nothing else
    assert states[RAW, "2024"] == (KeyState.CURRENT, "fetched")
    assert states[SALES, "2024"] == (KeyState.CURRENT, "data id matches")


def test_only_expected_raw_keys_can_be_changed() -> None:
    with pytest.raises(PlanError) as raised:
        plan(
            planned_at=PLANNED_AT,
            expected=_expected(years=YEARS),
            hashes=HASHES,
            holdings=_built(years=YEARS),
            unoffered=frozenset(),
            changed={KeyRef(asset=SALES, key="2024"): "synthetic reason"},
        )

    assert "only expected raw keys can be changed, not example.sales 2024" in str(
        raised.value
    )
