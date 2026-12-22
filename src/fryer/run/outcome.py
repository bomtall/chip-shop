from typing import TYPE_CHECKING

from fryer.store.ledger_export import RunOutcome, StepOutcome

if TYPE_CHECKING:
    from collections.abc import Iterable

    from fryer.store.ledger_export import StepRow


def run_outcome(*, standing: Iterable[StepRow]) -> RunOutcome:
    """Give a run's outcome from the steps its expected keys last stopped at.

    Of what stands once the run is done, not only of what it did: a key left
    alone, waiting out its backoff, is still failed or held, and a run that
    exits 0 says nothing is. A failure is the worse news: it may hide a hold
    the key would have had.
    """
    outcomes = {step.outcome for step in standing}
    if StepOutcome.FAILED in outcomes:
        return RunOutcome.FAILED
    if StepOutcome.HELD in outcomes:
        return RunOutcome.HELD
    return RunOutcome.SUCCEEDED
