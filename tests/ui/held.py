from typing import TYPE_CHECKING

from fryer.store.ledger_export import (
    CheckRow,
    StepAction,
    StepOutcome,
    StepRow,
    WaiverRow,
)
from fryer.validate.validator import ValidatorName
from tests.run.sample_output import SALES_2025_REBUILT, THIRD, THIRD_RUN, held_check
from tests.store.sample_export import SALES, sample_rows, sample_time
from tests.ui.space import exported_space

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.ledger_export import Row

# The sample export's two runs, then a third that rebuilds sales 2025 to
# content its waiver does not name, so it is held: its row count fails, as
# before, a negative price fails too, which a new waiver excuses, and its
# columns pass
HELD = CheckRow(
    run=THIRD,
    asset=SALES,
    key="2025",
    content_hash=SALES_2025_REBUILT,
    validator=held_check().validator,
    column_name=held_check().column_name,
    passed=False,
    measured=held_check().measured,
    expected=held_check().expected,
)
WAIVED = HELD.model_copy(
    update={
        "validator": ValidatorName.VALUE_RANGE,
        "column_name": "price",
        "measured": "-5.0 to 275000.0",
        "expected": "from 0 to inf",
    }
)
PASSED = HELD.model_copy(
    update={
        "validator": ValidatorName.COLUMNS_MATCH,
        "passed": True,
        "measured": "16 columns",
        "expected": "the 16 declared columns",
    }
)


def waiver_of(*, check: CheckRow) -> WaiverRow:
    assert check.measured is not None
    return WaiverRow(
        run=check.run,
        asset=check.asset,
        key=check.key,
        content_hash=check.content_hash,
        validator=check.validator,
        column_name=check.column_name,
        measured=check.measured,
        reason="synthetic: a genuine refund",
    )


def _step(*, action: StepAction, outcome: StepOutcome) -> StepRow:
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


def held_rows() -> list[Row]:
    return [
        *(row for table in sample_rows().values() for row in table),
        THIRD_RUN,
        _step(action=StepAction.BUILD, outcome=StepOutcome.SUCCEEDED),
        _step(action=StepAction.VALIDATE, outcome=StepOutcome.HELD),
        HELD,
        WAIVED,
        PASSED,
        waiver_of(check=WAIVED),
    ]


def held_space(*, folder: Path) -> Path:
    # As the third run exported it
    return exported_space(folder=folder, rows=held_rows(), run=THIRD)
