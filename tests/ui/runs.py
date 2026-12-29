from datetime import timedelta

from fryer.core.ids import RunId
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    StepAction,
    StepOutcome,
    StepRow,
)
from tests.store.sample_export import GIT_SHA, sample_time

RAW = "raw.land_registry.price_paid"
SALES = "land_registry.price_paid"
# Three nights: one held, one killed part way, and one with nothing to do
HELD, KILLED, IDLE = RunId("night-1"), RunId("night-2"), RunId("night-3")
# Free text, as a source's error is, with what would end a table's cell or row
ERROR = "404 | not found\nat the source"


def _run(
    *, run: RunId, day: int, took: timedelta | None, outcome: RunOutcome
) -> RunRow:
    started = sample_time(day=day, minute=0)
    return RunRow(
        run=run,
        started_at=started,
        ended_at=None if took is None else started + took,
        git_sha=GIT_SHA,
        git_dirty=run == IDLE,
        image_digest=None,
        outcome=outcome,
    )


def _step(  # noqa: PLR0913 - a step is all of these
    *,
    run: RunId,
    day: int,
    action: StepAction,
    asset: str | None,
    key: str | None,
    outcome: StepOutcome,
    error: str | None,
) -> StepRow:
    started = sample_time(day=day, minute=1)
    return StepRow(
        run=run,
        action=action,
        asset=asset,
        key=key,
        started_at=started,
        ended_at=started + timedelta(seconds=2.5),
        bytes_written=1_234_567,
        spend_gbp=0.0,
        outcome=outcome,
        error=error,
        proof_kind=None,
        proof_keys=None,
    )


RUNS = (
    _run(run=HELD, day=1, took=timedelta(minutes=3), outcome=RunOutcome.HELD),
    _run(run=KILLED, day=2, took=None, outcome=RunOutcome.INTERRUPTED),
    _run(run=IDLE, day=3, took=timedelta(seconds=4), outcome=RunOutcome.SUCCEEDED),
)
STEPS = (
    _step(
        run=HELD,
        day=1,
        action=StepAction.PLAN,
        asset=None,
        key=None,
        outcome=StepOutcome.SUCCEEDED,
        error=None,
    ),
    *(
        _step(
            run=HELD,
            day=1,
            action=action,
            asset=asset,
            key="2024",
            outcome=outcome,
            error=None,
        )
        for action, asset, outcome in (
            (StepAction.FETCH, RAW, StepOutcome.SUCCEEDED),
            (StepAction.BUILD, SALES, StepOutcome.SUCCEEDED),
            (StepAction.VALIDATE, SALES, StepOutcome.HELD),
        )
    ),
    _step(
        run=KILLED,
        day=2,
        action=StepAction.FETCH,
        asset=RAW,
        key="2025",
        outcome=StepOutcome.FAILED,
        error=ERROR,
    ),
)
