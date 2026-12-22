import pytest

from fryer.run.outcome import run_outcome
from fryer.store.ledger_export import RunOutcome, StepAction, StepOutcome, StepRow
from tests.run.test_attempts import FIRST, step_row


def _stopped(*, key: str, outcome: StepOutcome) -> StepRow:
    return step_row(
        run=FIRST,
        action=StepAction.VALIDATE,
        asset="example.sales",
        key=key,
        outcome=outcome,
    )


HELD = _stopped(key="2014", outcome=StepOutcome.HELD)
FAILED = _stopped(key="2015", outcome=StepOutcome.FAILED)


@pytest.mark.parametrize(
    ("standing", "outcome"),
    [
        ((), RunOutcome.SUCCEEDED),
        ((HELD,), RunOutcome.HELD),
        ((HELD, FAILED), RunOutcome.FAILED),
        ((FAILED, HELD), RunOutcome.FAILED),
        ((FAILED,), RunOutcome.FAILED),
    ],
)
def test_a_failure_outranks_a_hold_and_a_hold_a_success(
    standing: tuple[StepRow, ...], outcome: RunOutcome
) -> None:
    assert run_outcome(standing=standing) == outcome
