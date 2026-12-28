from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import RunRow, StepRow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.ids import RunId
    from fryer.store.exported import Exported


class RunHistory(FrozenModel):
    run: RunRow
    # Every step it recorded, in the order it recorded them
    steps: tuple[StepRow, ...]
    # The keys it took a step on, of any asset
    keys: int


def last_runs(*, exported: Exported, count: int) -> tuple[RunHistory, ...]:
    # Newest first, as the ledger's newest export recorded them, with an
    # interrupted run among them once a later run has exported it
    steps: dict[RunId, list[StepRow]] = {}
    for step in exported.steps:
        steps.setdefault(step.run, []).append(step)
    return tuple(
        RunHistory(
            run=run,
            steps=tuple(steps.get(run.run, ())),
            keys=_keys(steps=steps.get(run.run, ())),
        )
        for run in reversed(exported.runs[-count:])
    )


def _keys(*, steps: Sequence[StepRow]) -> int:
    return len(
        {
            KeyRef(asset=step.asset, key=step.key)
            for step in steps
            if step.asset is not None and step.key is not None
        }
    )
