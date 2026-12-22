from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from fryer.run.retries import (
    RETRIES,
    Retries,
    Streak,
    alerted,
    retry_at,
    streaks,
    waiting,
)
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome, StepRow
from tests.run.test_attempts import FIRST, SECOND, THIRD, step_row

if TYPE_CHECKING:
    from fryer.core.ids import RunId

SALES = "example.sales"
REF = KeyRef(asset=SALES, key="2025")
OTHER = KeyRef(asset=SALES, key="2024")
RETRY = Retries(
    first_wait=timedelta(hours=1), longest_wait=timedelta(hours=3), alert_after=2
)


def _step(*, run: RunId, outcome: StepOutcome, ref: KeyRef) -> StepRow:
    return step_row(
        run=run, action=StepAction.BUILD, asset=ref.asset, key=ref.key, outcome=outcome
    )


def _at(*, day: int, hour: int) -> datetime:
    return datetime(2026, 11, day, hour, 0, tzinfo=UTC)


def test_a_streak_counts_the_attempts_in_a_row_that_did_not_get_through() -> None:
    held = step_row(
        run=THIRD,
        action=StepAction.VALIDATE,
        asset=SALES,
        key="2025",
        outcome=StepOutcome.HELD,
    )
    steps = [
        _step(run=FIRST, outcome=StepOutcome.FAILED, ref=REF),
        _step(run=SECOND, outcome=StepOutcome.FAILED, ref=REF),
        _step(run=THIRD, outcome=StepOutcome.SUCCEEDED, ref=REF),
        held,
    ]

    assert streaks(steps=steps) == {
        REF: Streak(asset=SALES, key="2025", attempts=3, last=held)
    }


def test_an_attempt_that_got_through_ends_a_streak() -> None:
    failed = _step(run=THIRD, outcome=StepOutcome.FAILED, ref=REF)
    steps = [
        _step(run=FIRST, outcome=StepOutcome.FAILED, ref=REF),
        _step(run=SECOND, outcome=StepOutcome.SUCCEEDED, ref=REF),
        failed,
        _step(run=THIRD, outcome=StepOutcome.SUCCEEDED, ref=OTHER),
    ]

    assert streaks(steps=steps) == {
        REF: Streak(asset=SALES, key="2025", attempts=1, last=failed)
    }


def test_a_skipped_run_neither_ends_nor_lengthens_a_streak() -> None:
    steps = [
        _step(run=FIRST, outcome=StepOutcome.FAILED, ref=REF),
        # Skipped as an input failed, which says nothing of this key
        _step(run=SECOND, outcome=StepOutcome.SKIPPED, ref=REF),
        _step(run=THIRD, outcome=StepOutcome.FAILED, ref=REF),
    ]

    assert [each.attempts for each in streaks(steps=steps).values()] == [2]


def test_each_failure_in_a_row_doubles_the_wait_up_to_the_longest() -> None:
    def retried(*, attempts: int) -> datetime:
        last = _step(run=FIRST, outcome=StepOutcome.FAILED, ref=REF)
        streak = Streak(asset=SALES, key="2025", attempts=attempts, last=last)
        return retry_at(streak=streak, retries=RETRY)

    assert [retried(attempts=attempts) for attempts in (1, 2, 3)] == [
        _at(day=1, hour=3),
        _at(day=1, hour=4),
        _at(day=1, hour=5),
    ]


@pytest.mark.parametrize(
    ("now", "left"),
    [(_at(day=3, hour=3), {REF: _at(day=3, hour=4)}), (_at(day=3, hour=4), {})],
)
def test_a_failed_key_waits_until_its_backoff_has_passed(
    now: datetime, left: dict[KeyRef, datetime]
) -> None:
    steps = [
        _step(run=SECOND, outcome=StepOutcome.FAILED, ref=REF),
        _step(run=THIRD, outcome=StepOutcome.FAILED, ref=REF),
        _step(run=THIRD, outcome=StepOutcome.SUCCEEDED, ref=OTHER),
    ]

    # Failed twice in a row, the last at 02:00, so left for two hours
    assert waiting(steps=steps, retries=RETRY, now=now) == left


def test_a_key_is_alerted_on_from_its_set_number_of_failures_in_a_row() -> None:
    once = [_step(run=FIRST, outcome=StepOutcome.FAILED, ref=REF)]
    twice = [*once, _step(run=SECOND, outcome=StepOutcome.FAILED, ref=REF)]
    thrice = [*twice, _step(run=THIRD, outcome=StepOutcome.HELD, ref=REF)]

    assert alerted(run=FIRST, steps=once, retries=RETRY) == ()
    assert [
        each.attempts for each in alerted(run=SECOND, steps=twice, retries=RETRY)
    ] == [2]
    assert [
        each.attempts for each in alerted(run=THIRD, steps=thrice, retries=RETRY)
    ] == [3]


def test_only_a_key_the_run_itself_tried_is_alerted_on() -> None:
    steps = [
        _step(run=FIRST, outcome=StepOutcome.FAILED, ref=REF),
        _step(run=SECOND, outcome=StepOutcome.FAILED, ref=REF),
    ]

    # Left alone by the third run, waiting out its backoff
    assert alerted(run=THIRD, steps=steps, retries=RETRY) == ()


def test_the_retries_try_again_the_next_night_then_less_often() -> None:
    assert (RETRIES.first_wait, RETRIES.longest_wait, RETRIES.alert_after) == (
        timedelta(hours=1),
        timedelta(days=7),
        3,
    )


def test_a_key_is_alerted_on_after_at_least_one_attempt() -> None:
    with pytest.raises(ValidationError) as raised:
        Retries.model_validate(RETRIES.model_dump() | {"alert_after": 0})

    assert "greater than or equal to 1" in str(raised.value)
