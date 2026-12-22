from typing import TYPE_CHECKING

from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepOutcome, StepRow

if TYPE_CHECKING:
    from collections.abc import Iterable

UNSUCCESSFUL = frozenset({StepOutcome.FAILED, StepOutcome.HELD})


def last_attempts(*, steps: Iterable[StepRow]) -> dict[KeyRef, list[StepRow]]:
    # A key's last attempt is its steps in the last run that tried it, so an
    # older failure counts for nothing once a later run has got through. A skipped
    # step tried nothing, and a step of a whole run or asset is no key's attempt
    tried: dict[KeyRef, list[StepRow]] = {}
    for step in steps:
        if step.asset is None or step.key is None:
            continue
        if step.outcome != StepOutcome.SKIPPED:
            tried.setdefault(KeyRef(asset=step.asset, key=step.key), []).append(step)
    last: dict[KeyRef, list[StepRow]] = {}
    for ref, rows in tried.items():
        run = max(rows, key=lambda row: row.started_at).run
        last[ref] = [row for row in rows if row.run == run]
    return last


def failed_attempts(*, steps: Iterable[StepRow]) -> dict[KeyRef, StepRow]:
    failed: dict[KeyRef, StepRow] = {}
    for ref, rows in last_attempts(steps=steps).items():
        unsuccessful = [row for row in rows if row.outcome in UNSUCCESSFUL]
        if unsuccessful:
            failed[ref] = unsuccessful[0]
    return failed
