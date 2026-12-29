from typing import TYPE_CHECKING

import pytest

from fryer.core.ids import RunId
from fryer.run.status import (
    StatusError,
    newest_run,
    published_snapshots,
    seen_snapshot,
    status,
)
from fryer.store.exported import NOTHING, Exported
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    CheckRow,
    FetchRow,
    InputRow,
    ProbeRow,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    WaiverRow,
)
from tests.run.sample_output import (
    SALES_2025_REBUILT,
    THIRD,
    THIRD_RUN,
    held_check,
    held_postcodes,
    sample_status,
)
from tests.store.sample_export import (
    RAW,
    RAW_2024,
    SALES,
    SALES_2025,
    SECOND,
    sample_rows,
    sample_time,
)

if TYPE_CHECKING:
    from fryer.store.ledger_export import Row

CHECKED = sample_time(day=4, minute=0)


def _of[R: Row](*, rows: list[Row], row_type: type[R]) -> tuple[R, ...]:
    return tuple(row for row in rows if isinstance(row, row_type))


def _sample(*, more: tuple[Row, ...]) -> Exported:
    # The sample export's two runs, and whatever a later one recorded
    rows = [*(row for table in sample_rows().values() for row in table), *more]
    return Exported(
        runs=_of(rows=rows, row_type=RunRow),
        steps=_of(rows=rows, row_type=StepRow),
        versions=_of(rows=rows, row_type=VersionRow),
        inputs=_of(rows=rows, row_type=InputRow),
        fetches=_of(rows=rows, row_type=FetchRow),
        snapshot_entries=_of(rows=rows, row_type=SnapshotEntryRow),
        checks=_of(rows=rows, row_type=CheckRow),
        waivers=_of(rows=rows, row_type=WaiverRow),
        probes=_of(rows=rows, row_type=ProbeRow),
    )


def _step(*, action: StepAction, outcome: StepOutcome) -> StepRow:
    # Of the third run, which rebuilds sales 2025
    at = sample_time(day=3, minute=4)
    return StepRow(
        run=THIRD,
        action=action,
        asset=SALES,
        key="2025",
        started_at=at,
        ended_at=at,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=outcome,
        error=None,
        proof_kind=None,
        proof_keys=None,
    )


def _promoted(*, run: RunId, outcome: StepOutcome, error: str | None) -> StepRow:
    # A promotion step of the postcodes, a step of the whole asset
    at = sample_time(day=3, minute=1)
    return StepRow(
        run=run,
        action=StepAction.PROMOTE,
        asset=held_postcodes().asset,
        key=None,
        started_at=at,
        ended_at=at,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=outcome,
        error=error,
        proof_kind=None,
        proof_keys=None,
    )


def _third_run_holds_2025(*, checks: tuple[CheckRow, ...]) -> tuple[Row, ...]:
    # And holds the postcodes whole, as their change is not declared
    return (
        THIRD_RUN,
        _promoted(run=THIRD, outcome=StepOutcome.HELD, error=held_postcodes().reason),
        _step(action=StepAction.BUILD, outcome=StepOutcome.SUCCEEDED),
        _step(action=StepAction.VALIDATE, outcome=StepOutcome.HELD),
        *checks,
    )


def _held_row() -> CheckRow:
    check = held_check()
    return CheckRow(
        run=THIRD,
        asset=SALES,
        key="2025",
        content_hash=SALES_2025_REBUILT,
        validator=check.validator,
        column_name=check.column_name,
        passed=check.passed,
        measured=check.measured,
        expected=check.expected,
    )


def test_a_space_never_run_in_has_nothing_to_report() -> None:
    reported = status(checked_at=CHECKED, exported=NOTHING)

    assert reported.last_run is None
    assert reported.held == ()
    assert reported.freshness == ()


def test_readers_see_the_newest_snapshot_published() -> None:
    sample = _sample(more=())
    snapshots = published_snapshots(entries=sample.snapshot_entries)

    assert newest_run(snapshots=snapshots) == SECOND
    assert seen_snapshot(exported=sample) == {
        KeyRef.of(item=entry): entry.content_hash
        for entry in sample.snapshot_entries
        if entry.run == SECOND
    }


def test_readers_see_nothing_before_any_run_published() -> None:
    assert newest_run(snapshots={}) is None
    assert seen_snapshot(exported=NOTHING) == {}


def test_a_hold_a_waiver_released_and_published_stands_no_more() -> None:
    reported = status(checked_at=CHECKED, exported=_sample(more=()))

    assert reported.last_run is not None
    assert reported.last_run.run == SECOND
    assert reported.held == ()
    # The second run published 2025 and changed nothing of raw
    assert reported.freshness == sample_status().freshness


def test_the_status_example_is_what_the_sample_ledger_and_a_third_run_say() -> None:
    passed = _held_row().model_copy(
        update={"validator": "row_count_bounds", "passed": True, "column_name": "price"}
    )
    more = _third_run_holds_2025(checks=(_held_row(), passed))

    reported = status(checked_at=CHECKED, exported=_sample(more=more))

    assert reported == sample_status()


def test_a_hold_whose_content_readers_now_see_stands_no_more() -> None:
    # A waiver released what the third run held, and a later run published it
    fourth = RunId("sample-run-4")
    published = THIRD_RUN.model_copy(
        update={"run": fourth, "started_at": sample_time(day=4, minute=0)}
    )
    entries = [
        SnapshotEntryRow(
            run=fourth,
            asset=entry.asset,
            key=entry.key,
            content_hash=SALES_2025_REBUILT
            if (entry.asset, entry.key) == (SALES, "2025")
            else entry.content_hash,
        )
        for entry in _sample(more=()).snapshot_entries
        if entry.run == SECOND
    ]
    more = (*_third_run_holds_2025(checks=(_held_row(),)), published, *entries)

    reported = status(checked_at=CHECKED, exported=_sample(more=more))

    assert reported.held == ()


@pytest.mark.parametrize("outcome", [StepOutcome.SUCCEEDED, StepOutcome.SKIPPED])
def test_an_asset_hold_stands_until_a_later_promotion_step_ends_it(
    outcome: StepOutcome,
) -> None:
    # Promoted once declared, or no longer waiting for promotion
    fourth = RunId("sample-run-4")
    more = (
        *_third_run_holds_2025(checks=(_held_row(),)),
        _promoted(run=fourth, outcome=outcome, error=None),
    )

    reported = status(checked_at=CHECKED, exported=_sample(more=more))

    assert reported.held_assets == ()


def test_an_asset_hold_with_no_reason_is_refused() -> None:
    more = (_promoted(run=THIRD, outcome=StepOutcome.HELD, error=None),)

    with pytest.raises(StatusError) as raised:
        status(checked_at=CHECKED, exported=_sample(more=more))

    assert "ons.postcode_directory was held in run sample-run-3" in str(raised.value)


def _waiver_of(*, check: CheckRow) -> WaiverRow:
    # A check that measured nothing cannot be waived
    assert check.measured is not None
    return WaiverRow(
        run=check.run,
        asset=check.asset,
        key=check.key,
        content_hash=check.content_hash,
        validator=check.validator,
        column_name=check.column_name,
        measured=check.measured,
        reason="synthetic: genuine",
    )


def test_a_hold_lists_only_the_checks_no_waiver_excuses() -> None:
    # As the run's alert does, so no one is asked to waive a check again
    waived = _held_row().model_copy(
        update={"validator": "value_range", "column_name": "price", "measured": "-5"}
    )
    more = (
        *_third_run_holds_2025(checks=(waived, _held_row())),
        _waiver_of(check=waived),
    )

    reported = status(checked_at=CHECKED, exported=_sample(more=more))

    assert reported == sample_status()


def test_a_waiver_of_other_content_leaves_its_check_holding() -> None:
    other = _held_row().model_copy(update={"content_hash": SALES_2025})
    more = (*_third_run_holds_2025(checks=(_held_row(),)), _waiver_of(check=other))

    reported = status(checked_at=CHECKED, exported=_sample(more=more))

    assert reported == sample_status()


def test_a_hold_whose_every_failed_check_is_waived_is_refused() -> None:
    more = (
        *_third_run_holds_2025(checks=(_held_row(),)),
        _waiver_of(check=_held_row()),
    )

    with pytest.raises(StatusError) as raised:
        status(checked_at=CHECKED, exported=_sample(more=more))

    assert "records no check that failed unwaived" in str(raised.value)


def test_a_hold_with_no_failed_check_on_record_is_refused() -> None:
    more = _third_run_holds_2025(checks=())

    with pytest.raises(StatusError) as raised:
        status(checked_at=CHECKED, exported=_sample(more=more))

    assert (
        "land_registry.price_paid 2025 was held in run sample-run-3,"
        " but the ledger records no check that failed unwaived"
    ) in str(raised.value)


def test_a_publish_with_no_step_dates_from_its_run_start() -> None:
    # Recorded by the next run, after this one was killed between its swap
    # and the ledger's record of it, so when it was published is lost
    killed = RunId("sample-run-3")
    started = sample_time(day=3, minute=0)
    run = THIRD_RUN.model_copy(
        update={
            "run": killed,
            "started_at": started,
            "ended_at": None,
            "outcome": "interrupted",
        }
    )
    entries = [
        SnapshotEntryRow(
            run=killed,
            asset=entry.asset,
            key=entry.key,
            content_hash=entry.content_hash,
        )
        for entry in _sample(more=()).snapshot_entries
        if entry.run == SECOND
    ]
    entries.append(
        SnapshotEntryRow(run=killed, asset=RAW, key="2026", content_hash=RAW_2024)
    )

    reported = status(checked_at=CHECKED, exported=_sample(more=(run, *entries)))

    raw = next(each for each in reported.freshness if each.asset == RAW)
    assert raw.newest_key == "2026"
    assert raw.changed_at == started
