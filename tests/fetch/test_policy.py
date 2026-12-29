from datetime import timedelta

import pytest
from pydantic import ValidationError

from fryer.core.graph import load_graph
from fryer.fetch.policy import POLITE, Policy
from tests.core.declarations import DATASETS

ONS = "www.ons.gov.uk"
SECOND = timedelta(seconds=1)


def test_the_polite_defaults_wait_and_space_requests() -> None:
    assert (POLITE.attempts, POLITE.first_wait, POLITE.longest_wait) == (
        4,
        timedelta(seconds=5),
        timedelta(minutes=2),
    )
    assert POLITE.interval == SECOND
    assert POLITE.slower == {ONS: 2 * SECOND}
    assert (POLITE.slowest, POLITE.slow_after) == (10_000, timedelta(minutes=1))
    assert POLITE.largest == 32 * 2**30


def test_the_ons_site_is_paced_slower_than_every_other_host() -> None:
    # It answered the seventh of fryer's requests a second apart with a 429,
    # and none of 21 sent two seconds apart
    assert POLITE.interval_for(host=ONS) == 2 * SECOND
    assert POLITE.interval_for(host="files.example.test") == SECOND


def test_each_host_paced_slower_is_one_a_declaration_declares() -> None:
    # Named as a declaration names it, so a host misspelt is not left at the
    # interval of every other host without a word
    declared = {
        host
        for declaration in load_graph(directory=DATASETS).declarations.values()
        if (source := declaration.source) is not None
        for host in source.hosts
    }

    assert set(POLITE.slower) <= declared


def _slowed(*, slower: timedelta) -> Policy:
    return Policy.model_validate(
        POLITE.model_dump() | {"slower": {"files.example.test": slower}}
    )


def test_a_host_may_be_paced_as_slowly_as_the_longest_wait() -> None:
    policy = _slowed(slower=POLITE.longest_wait)

    assert policy.interval_for(host="files.example.test") == POLITE.longest_wait


# No longer than the run's interval is not slower; longer than the longest wait
# is refused, as a crawl delay that long gives up on the host
@pytest.mark.parametrize("slower", [SECOND, SECOND / 2, POLITE.longest_wait + SECOND])
def test_a_host_paced_slower_waits_past_the_interval_and_within_a_wait(
    slower: timedelta,
) -> None:
    with pytest.raises(ValidationError) as raised:
        _slowed(slower=slower)

    assert (
        "slower's interval for files.example.test must be longer than interval"
        " and no longer than longest_wait"
    ) in str(raised.value)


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
