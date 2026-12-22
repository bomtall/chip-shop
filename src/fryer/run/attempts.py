from typing import TYPE_CHECKING

from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepOutcome, StepRow

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from fryer.core.ids import RunId

UNSUCCESSFUL = frozenset({StepOutcome.FAILED, StepOutcome.HELD})


def attempts(*, steps: Iterable[StepRow]) -> dict[KeyRef, list[list[StepRow]]]:
    # Each key's attempts, oldest first: an attempt is its steps in one run. A
    # skipped step tried nothing, and a step of a whole run or asset is no key's
    # attempt
    tried: dict[KeyRef, dict[RunId, list[StepRow]]] = {}
    for step in steps:
        if step.asset is None or step.key is None:
            continue
        if step.outcome != StepOutcome.SKIPPED:
            ref = KeyRef(asset=step.asset, key=step.key)
            tried.setdefault(ref, {}).setdefault(step.run, []).append(step)
    return {
        ref: sorted(runs.values(), key=lambda rows: max(row.started_at for row in rows))
        for ref, runs in tried.items()
    }


def last_attempts(*, steps: Iterable[StepRow]) -> dict[KeyRef, list[StepRow]]:
    # So an older failure counts for nothing once a later run has got through
    return {ref: each[-1] for ref, each in attempts(steps=steps).items()}


def unsuccessful(*, attempt: Sequence[StepRow]) -> StepRow | None:
    # The step an attempt failed or was held at, None if it got through
    return next((row for row in attempt if row.outcome in UNSUCCESSFUL), None)


def failed_attempts(*, steps: Iterable[StepRow]) -> dict[KeyRef, StepRow]:
    failed: dict[KeyRef, StepRow] = {}
    for ref, rows in last_attempts(steps=steps).items():
        step = unsuccessful(attempt=rows)
        if step is not None:
            failed[ref] = step
    return failed
