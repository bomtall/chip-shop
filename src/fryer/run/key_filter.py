from typing import TYPE_CHECKING

from pydantic import field_validator

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.period import KeyFormatError, Span, period_span

if TYPE_CHECKING:
    from fryer.store.interface import KeyRef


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
        span = period_span(key=ref.key)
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


def _period(*, key: Key) -> Span:
    span = period_span(key=key)
    if span is None:
        msg = f"{key!r} is not a period, such as 2020, 2020-Q2, 2020-06 or 2020-06-30"
        raise KeyFormatError(msg)
    return span
