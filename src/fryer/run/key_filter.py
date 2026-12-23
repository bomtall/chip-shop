from dataclasses import dataclass
from datetime import date, timedelta
from typing import TYPE_CHECKING

from pydantic import field_validator

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.period import KeyFormatError, Step, first_day, key_of, period_on

if TYPE_CHECKING:
    from fryer.store.interface import KeyRef


@dataclass(frozen=True, kw_only=True)
class _Span:
    # The days a period covers, both included
    first: date
    last: date


class KeyFilter(FrozenModel):
    # The keys a backfill asks for; a run takes what they wait for with them,
    # and nothing else. None leaves that part open
    assets: frozenset[AssetName] | None
    # Both ends included, each a whole period, compared by the days it covers:
    # a key counts when any of its days falls within the range, so from 2020-06
    # takes 2020, and to 2020-Q2 takes 2020-06. A key that names no period, as a
    # region code or a version does, is in no range, so a bound leaves it out
    first: Key | None
    last: Key | None

    @field_validator("first", "last")
    @classmethod
    def _a_period(cls, bound: Key | None) -> Key | None:
        return None if bound is None else period_bound(text=bound)

    def asks(self, *, ref: KeyRef) -> bool:
        if self.assets is not None and ref.asset not in self.assets:
            return False
        if self.first is None and self.last is None:
            return True
        span = _span(key=ref.key)
        return (
            span is not None
            and (self.first is None or span.last >= _period(key=self.first).first)
            and (self.last is None or span.first <= _period(key=self.last).last)
        )

    def backwards(self) -> bool:
        # From 2022-06 to 2022 asks for the rest of 2022, so it is not backwards
        if self.first is None or self.last is None:
            return False
        return _period(key=self.first).first > _period(key=self.last).last


# A scheduled run's: every key the plan works
EVERY_KEY = KeyFilter(assets=None, first=None, last=None)


def period_bound(*, text: str) -> Key:
    # A bound names a whole period, so it covers days: 2013-1 is no month, and
    # would ask for nothing at all
    _period(key=text)
    return text


def _span(*, key: Key) -> _Span | None:
    try:
        return _period(key=key)
    except KeyFormatError:
        return None


def _period(*, key: Key) -> _Span:
    # In whichever step's format the key is written, as one asset's keys may mix
    for step in Step:
        try:
            first = first_day(step=step, key=key)
        except KeyFormatError:
            continue
        return _Span(first=first, last=_last_day(step=step, first=first))
    msg = f"{key!r} is not a period, such as 2020, 2020-Q2, 2020-06 or 2020-06-30"
    raise KeyFormatError(msg)


def _last_day(*, step: Step, first: date) -> date:
    # The day before the next period's first, or the calendar's last
    if step == Step.DAY:
        return first
    after = key_of(step=step, period=period_on(step=step, day=first) + 1)
    try:
        return first_day(step=step, key=after) - timedelta(days=1)
    except KeyFormatError:
        return date.max
