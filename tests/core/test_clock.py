from datetime import UTC, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from fryer.core.clock import ClockError, FrozenClock, SystemClock, UtcDatetime
from fryer.core.frozen import FrozenModel

START = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)
LONDON_SUMMER = timezone(timedelta(hours=1))


class _Stamped(FrozenModel):
    at: UtcDatetime


def test_a_frozen_clock_stands_still() -> None:
    clock = FrozenClock(at=START)

    assert clock.now() == clock.now() == START


def test_a_frozen_clock_advances_when_told() -> None:
    clock = FrozenClock(at=START)

    clock.advance(by=timedelta(minutes=10))
    clock.advance(by=timedelta(0))

    assert clock.now() == START + timedelta(minutes=10)


def test_a_frozen_clock_does_not_go_back() -> None:
    clock = FrozenClock(at=START)

    with pytest.raises(ClockError) as raised:
        clock.advance(by=timedelta(seconds=-1))

    assert "a clock does not go back" in str(raised.value)
    assert clock.now() == START


@pytest.mark.parametrize(
    "at",
    [
        START.replace(tzinfo=None),
        START.astimezone(LONDON_SUMMER),
        START.astimezone(ZoneInfo("Europe/London")),
    ],
    ids=["no zone", "another offset", "a zone at zero only in winter"],
)
def test_a_frozen_clock_starts_only_at_a_utc_time(at: datetime) -> None:
    with pytest.raises(ClockError) as raised:
        FrozenClock(at=at)

    assert "times are UTC, but" in str(raised.value)


def test_the_system_clock_reads_utc() -> None:
    clock = SystemClock()

    assert clock.now().tzinfo is UTC


def test_a_utc_time_is_kept() -> None:
    assert _Stamped(at=START).at == START


@pytest.mark.parametrize(
    "zone", [timezone(timedelta(0)), ZoneInfo("UTC")], ids=["zero offset", "UTC zone"]
)
def test_any_utc_zone_is_kept_as_utc(zone: timezone | ZoneInfo) -> None:
    stamped = _Stamped(at=START.astimezone(zone))

    assert stamped.at.tzinfo is UTC
    assert stamped.model_dump_json() == '{"at":"2026-11-01T02:00:00Z"}'


def test_a_winter_london_time_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        _Stamped(at=START.astimezone(ZoneInfo("Europe/London")))

    assert "times are UTC, but 2026-11-01T02:00:00+00:00 is not" in str(raised.value)


def test_a_time_at_another_offset_is_refused() -> None:
    at = datetime(2026, 7, 1, 3, 0, tzinfo=LONDON_SUMMER)

    with pytest.raises(ValidationError) as raised:
        _Stamped(at=at)

    assert "times are UTC, but 2026-07-01T03:00:00+01:00 is not" in str(raised.value)


def test_a_time_without_a_zone_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        _Stamped.model_validate({"at": "2026-11-01T02:00:00"})

    assert "Input should have timezone info" in str(raised.value)
