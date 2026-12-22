from datetime import timedelta

import pytest
from pydantic import ValidationError

from fryer.core.backoff import Backoff

BACKOFF = Backoff(first_wait=timedelta(hours=1), longest_wait=timedelta(hours=5))


@pytest.mark.parametrize(
    ("failures", "hours"), [(1, 1), (2, 2), (3, 4), (4, 5), (5, 5)]
)
def test_the_wait_doubles_with_each_failure_up_to_the_longest(
    failures: int, hours: int
) -> None:
    assert BACKOFF.wait(failures=failures) == timedelta(hours=hours)


def test_a_key_failing_for_years_waits_the_longest() -> None:
    # Two to the power of this many hours is far past what a timedelta holds
    assert BACKOFF.wait(failures=10_000) == timedelta(hours=5)


def test_the_longest_wait_is_at_least_the_first() -> None:
    with pytest.raises(ValidationError) as raised:
        Backoff(first_wait=timedelta(hours=2), longest_wait=timedelta(hours=1))

    assert "longest_wait must be at least first_wait" in str(raised.value)


def test_a_wait_is_longer_than_zero() -> None:
    with pytest.raises(ValidationError) as raised:
        Backoff(first_wait=timedelta(0), longest_wait=timedelta(hours=1))

    assert "greater than 0 seconds" in str(raised.value)
