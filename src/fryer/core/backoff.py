from datetime import timedelta
from typing import Annotated, Self

from pydantic import Field, model_validator

from fryer.core.frozen import FrozenModel

Positive = Annotated[timedelta, Field(gt=timedelta(0))]


class Backoff(FrozenModel):
    # Doubled after each failure in a row, up to longest_wait
    first_wait: Positive
    longest_wait: Positive

    @model_validator(mode="after")
    def _waits_in_order(self) -> Self:
        if self.longest_wait < self.first_wait:
            msg = "longest_wait must be at least first_wait"
            raise ValueError(msg)
        return self

    def wait(self, *, failures: int) -> timedelta:
        # Doubled one failure at a time, not raised to a power, so a key that
        # has failed for years waits the longest, not past what a timedelta holds
        wait = self.first_wait
        for _ in range(1, failures):
            wait = min(wait * 2, self.longest_wait)
        return wait
