from datetime import timedelta
from typing import Annotated, Self

from pydantic import Field, model_validator

from fryer.core.frozen import FrozenModel

Positive = Annotated[timedelta, Field(gt=timedelta(0))]


class Policy(FrozenModel):
    # How hard a fetch tries, and how gently: every request, robots.txt and each
    # redirect included, is paced and retried by these
    attempts: int = Field(ge=1)
    # Doubled after each transient failure, up to longest_wait
    first_wait: Positive
    # A source asking to be left longer than this is given up on for the run,
    # not waited for
    longest_wait: Positive
    # Between the starts of two requests to one host
    interval: Positive
    # For each step of a request, such as one read, not for a whole download
    timeout: Positive
    # A body that averages fewer bytes a second than this, once it has taken
    # longer than slow_after, is broken off and tried again: a trickle that
    # never quite stops would otherwise outlast every timeout
    slowest: int = Field(gt=0)
    slow_after: Positive

    @model_validator(mode="after")
    def _waits_in_order(self) -> Self:
        if self.longest_wait < self.first_wait:
            msg = "longest_wait must be at least first_wait"
            raise ValueError(msg)
        return self


# A nightly batch can afford to wait, and a public server should not notice it:
# three retries over 35 seconds, one request a second to each host, and a
# download started again if it averages under 10 kB a second past its first minute
POLITE = Policy(
    attempts=4,
    first_wait=timedelta(seconds=5),
    longest_wait=timedelta(minutes=2),
    interval=timedelta(seconds=1),
    timeout=timedelta(minutes=1),
    slowest=10_000,
    slow_after=timedelta(minutes=1),
)
