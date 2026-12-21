from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.core.clock import FrozenClock
from fryer.fetch.errors import TransientError
from fryer.fetch.policy import POLITE
from fryer.fetch.speed import at_least
from tests.fetch.local import START

if TYPE_CHECKING:
    from collections.abc import Iterator

URL = "https://files.example.test/data/a.csv"
# One chunk at exactly the slowest speed allowed, if it took a second
STEADY = b"x" * POLITE.slowest
SECOND = timedelta(seconds=1)


def _arriving(
    *, clock: FrozenClock, chunks: list[bytes], every: timedelta
) -> Iterator[bytes]:
    # Each chunk arrives once the clock has moved on by every
    for chunk in chunks:
        clock.advance(by=every)
        yield chunk


def _read(*, clock: FrozenClock, chunks: list[bytes], every: timedelta) -> bytes:
    arriving = _arriving(clock=clock, chunks=chunks, every=every)
    return b"".join(at_least(chunks=arriving, url=URL, policy=POLITE, clock=clock))


def test_a_body_at_the_slowest_speed_allowed_arrives_whole() -> None:
    clock = FrozenClock(at=START)
    chunks = [STEADY] * 120

    assert _read(clock=clock, chunks=chunks, every=SECOND) == STEADY * 120


def test_a_body_however_slow_is_let_be_for_the_first_minute() -> None:
    clock = FrozenClock(at=START)
    # Nothing for half a minute, then one byte as the minute ends
    chunks = [b"", b"x"]

    assert _read(clock=clock, chunks=chunks, every=timedelta(seconds=30)) == b"x"


def test_a_body_slower_than_allowed_past_the_first_minute_is_broken_off() -> None:
    clock = FrozenClock(at=START)
    # One byte short of the slowest speed allowed
    chunks = [STEADY] * 60 + [STEADY[:-1]]
    arriving = _arriving(clock=clock, chunks=chunks, every=SECOND)

    with pytest.raises(TransientError) as raised:
        b"".join(at_least(chunks=arriving, url=URL, policy=POLITE, clock=clock))

    assert f"{URL} sent 609999 bytes in 0:01:01" in str(raised.value)
    assert "fewer than 10000 a second" in str(raised.value)
    assert raised.value.retry_after is None
