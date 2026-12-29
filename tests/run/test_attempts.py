from datetime import UTC, datetime

from fryer.core.ids import RunId
from fryer.run.attempts import failed_attempts
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome, StepRow

SALES = "example.sales"
FIRST, SECOND = RunId("synthetic-run-1"), RunId("synthetic-run-2")
THIRD = RunId("synthetic-run-3")


# Each run comes a day after the one before
DAYS = {FIRST: 1, SECOND: 2, THIRD: 3}
ERROR = "synthetic error"


def step_row(
    *,
    run: RunId,
    action: StepAction,
    asset: str | None,
    key: str | None,
    outcome: StepOutcome,
) -> StepRow:
    at = datetime(2026, 11, DAYS[run], 2, 0, tzinfo=UTC)
    return StepRow(
        run=run,
        action=action,
        asset=asset,
        key=key,
        started_at=at,
        ended_at=at,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=outcome,
        # A hold is the checks' verdict, not an error
        error=ERROR if outcome == StepOutcome.FAILED else None,
        proof_kind=None,
        proof_keys=None,
    )


def _build(*, run: RunId, outcome: StepOutcome) -> StepRow:
    return step_row(
        run=run,
        action=StepAction.BUILD,
        asset=SALES,
        key="2025",
        outcome=outcome,
    )


def test_a_failed_or_held_step_fails_its_key() -> None:
    failed = _build(run=FIRST, outcome=StepOutcome.FAILED)
    held = step_row(
        run=FIRST,
        action=StepAction.VALIDATE,
        asset=SALES,
        key="2024",
        outcome=StepOutcome.HELD,
    )

    assert failed_attempts(steps=[failed, held]) == {
        KeyRef(asset=SALES, key="2025"): failed,
        KeyRef(asset=SALES, key="2024"): held,
    }


def test_a_later_run_that_got_through_clears_a_failure() -> None:
    steps = [
        _build(run=FIRST, outcome=StepOutcome.FAILED),
        _build(run=SECOND, outcome=StepOutcome.SUCCEEDED),
    ]

    assert failed_attempts(steps=steps) == {}


def test_the_last_run_is_found_by_time_not_by_order() -> None:
    failed = _build(run=SECOND, outcome=StepOutcome.FAILED)

    steps = [failed, _build(run=FIRST, outcome=StepOutcome.SUCCEEDED)]

    assert failed_attempts(steps=steps) == {KeyRef(asset=SALES, key="2025"): failed}


def test_any_unsuccessful_step_of_the_last_run_fails_the_attempt() -> None:
    held = step_row(
        run=SECOND,
        action=StepAction.VALIDATE,
        asset=SALES,
        key="2025",
        outcome=StepOutcome.HELD,
    )
    steps = [_build(run=SECOND, outcome=StepOutcome.SUCCEEDED), held]

    assert failed_attempts(steps=steps) == {KeyRef(asset=SALES, key="2025"): held}


def test_skipped_steps_and_steps_of_no_key_are_no_attempt() -> None:
    steps = [
        _build(run=FIRST, outcome=StepOutcome.FAILED),
        # Skipped later because an input failed, which says nothing of this key
        _build(run=SECOND, outcome=StepOutcome.SKIPPED),
        step_row(
            run=SECOND,
            action=StepAction.PROBE,
            asset=SALES,
            key=None,
            outcome=StepOutcome.FAILED,
        ),
        step_row(
            run=SECOND,
            action=StepAction.PUBLISH,
            asset=None,
            key=None,
            outcome=StepOutcome.FAILED,
        ),
    ]

    assert list(failed_attempts(steps=steps)) == [KeyRef(asset=SALES, key="2025")]
    assert failed_attempts(steps=steps)[KeyRef(asset=SALES, key="2025")].run == FIRST
