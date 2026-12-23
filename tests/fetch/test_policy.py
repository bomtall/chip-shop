from datetime import timedelta

import pytest
from pydantic import ValidationError

from fryer.fetch.policy import POLITE, Policy


def test_the_polite_defaults_wait_and_space_requests() -> None:
    assert (POLITE.attempts, POLITE.first_wait, POLITE.longest_wait) == (
        4,
        timedelta(seconds=5),
        timedelta(minutes=2),
    )
    assert POLITE.interval == timedelta(seconds=1)
    assert (POLITE.slowest, POLITE.slow_after) == (10_000, timedelta(minutes=1))
    assert POLITE.largest == 32 * 2**30


def test_the_longest_wait_is_at_least_the_first() -> None:
    with pytest.raises(ValidationError) as raised:
        Policy.model_validate(
            POLITE.model_dump() | {"longest_wait": timedelta(seconds=1)}
        )

    assert "longest_wait must be at least first_wait" in str(raised.value)


@pytest.mark.parametrize(
    "name", ["first_wait", "longest_wait", "interval", "timeout", "slow_after"]
)
def test_a_wait_is_longer_than_zero(name: str) -> None:
    with pytest.raises(ValidationError) as raised:
        Policy.model_validate(POLITE.model_dump() | {name: timedelta(0)})

    assert "greater than 0 seconds" in str(raised.value)


@pytest.mark.parametrize("name", ["slowest", "largest"])
def test_a_speed_or_size_is_more_than_nothing(name: str) -> None:
    with pytest.raises(ValidationError) as raised:
        Policy.model_validate(POLITE.model_dump() | {name: 0})

    assert "greater than 0" in str(raised.value)


def test_there_is_at_least_one_attempt() -> None:
    with pytest.raises(ValidationError) as raised:
        Policy.model_validate(POLITE.model_dump() | {"attempts": 0})

    assert "greater than or equal to 1" in str(raised.value)
