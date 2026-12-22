from datetime import timedelta
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.backoff import Backoff
from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.run.attempts import attempts, unsuccessful
from fryer.store.ledger_export import StepRow

if TYPE_CHECKING:
    from collections.abc import Iterable
    from datetime import datetime

    from fryer.core.ids import RunId
    from fryer.store.interface import KeyRef


class Retries(Backoff):
    # How a failed key is tried again across runs: never given up on, but left
    # longer after each attempt in a row that failed, so a source that is down
    # for a week is not asked for the same file every night. A key is alerted on
    # at every failed attempt from its alert_after-th in a row
    alert_after: int = Field(ge=1)


# Runs are nightly: the first few failures in a row are retried by the next
# run, then every few nights, and at least once a week however long it fails
RETRIES = Retries(
    first_wait=timedelta(hours=1), longest_wait=timedelta(days=7), alert_after=3
)


class Streak(FrozenModel):
    # A key's attempts that failed or were held, in a row, up to its last
    asset: AssetName
    key: Key
    attempts: int = Field(ge=1)
    # The step the last of them failed or was held at
    last: StepRow


def streaks(*, steps: Iterable[StepRow]) -> dict[KeyRef, Streak]:
    # Only keys whose last attempt failed: one that got through has no streak
    found: dict[KeyRef, Streak] = {}
    for ref, each in attempts(steps=steps).items():
        in_a_row: list[StepRow] = []
        for attempt in reversed(each):
            step = unsuccessful(attempt=attempt)
            if step is None:
                break
            in_a_row.append(step)
        if in_a_row:
            found[ref] = Streak(
                asset=ref.asset, key=ref.key, attempts=len(in_a_row), last=in_a_row[0]
            )
    return found


def retry_at(*, streak: Streak, retries: Retries) -> datetime:
    return streak.last.started_at + retries.wait(failures=streak.attempts)


def waiting(
    *, steps: Iterable[StepRow], retries: Retries, now: datetime
) -> dict[KeyRef, datetime]:
    # Failed keys a run leaves alone, as their backoff has not yet passed, with
    # when each is tried again
    return {
        ref: again
        for ref, streak in streaks(steps=steps).items()
        for again in (retry_at(streak=streak, retries=retries),)
        if again > now
    }


def alerted(
    *, run: RunId, steps: Iterable[StepRow], retries: Retries
) -> tuple[Streak, ...]:
    # Keys this run tried and failed, once they have failed often enough in a
    # row that a person should look, for the run's summary (step 11.3)
    return tuple(
        streak
        for streak in streaks(steps=steps).values()
        if streak.last.run == run and streak.attempts >= retries.alert_after
    )
