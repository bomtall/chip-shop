from datetime import UTC, datetime, timedelta
from typing import Annotated, Protocol

from pydantic import AfterValidator, AwareDatetime, Field


class ClockError(Exception):
    pass


def _utc(value: datetime) -> datetime:
    # The zone, not the offset at this instant: London is at zero only in winter
    if value.tzinfo is None or value.tzinfo.utcoffset(None) != timedelta(0):
        msg = f"times are UTC, but {value.isoformat()} is not"
        raise ValueError(msg)
    return value.astimezone(UTC)


# Every time fryer stores or prints; a time in another zone is refused
UtcDatetime = Annotated[
    AwareDatetime,
    AfterValidator(_utc),
    Field(description="UTC, written with a Z suffix"),
]


class Clock(Protocol):
    # The one way to read the time, so a test can freeze it

    def now(self) -> datetime:
        """Return the current time, in UTC."""
        ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class FrozenClock:
    # Stands still until a test moves it, so every time a run records is known

    def __init__(self, *, at: datetime) -> None:
        self._now = _checked(at=at)

    def now(self) -> datetime:
        return self._now

    def advance(self, *, by: timedelta) -> None:
        if by < timedelta(0):
            msg = f"a clock does not go back, so it cannot advance by {by}"
            raise ClockError(msg)
        self._now += by


def _checked(*, at: datetime) -> datetime:
    try:
        return _utc(at)
    except ValueError as error:
        raise ClockError(str(error)) from error
