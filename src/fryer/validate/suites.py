from typing import TYPE_CHECKING

from fryer.core.declaration import RangeKeys
from fryer.core.period import Step
from fryer.core.vocabulary import ColumnKind, Suite, of_kind
from fryer.validate.dates import Interval, NoDateGaps

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import Keys, Table
    from fryer.validate.validator import Validator

_INTERVALS: Mapping[Suite, Interval] = {
    Suite.DAILY_SERIES: Interval.DAY,
    Suite.MONTHLY_SERIES: Interval.MONTH,
    Suite.YEARLY_SERIES: Interval.YEAR,
}

# The interval one step finer than a key's period, as no_date_gaps judges each
# key alone and finds no gap of a whole key within it: a month missing from a
# year, a day from a month. A day has no finer interval, so a day stays a day
_WITHIN: Mapping[Step, Interval] = {
    Step.YEAR: Interval.MONTH,
    Step.QUARTER: Interval.MONTH,
    Step.MONTH: Interval.DAY,
    Step.DAY: Interval.DAY,
}

_FINEST_FIRST = (Interval.DAY, Interval.MONTH, Interval.YEAR)


def suite_validators(
    *, suite: Suite, table: Table, keys: Keys | None
) -> tuple[Validator, ...]:
    interval = _INTERVALS[suite]
    if isinstance(keys, RangeKeys):
        # Only a range of periods has a key no gap could fit within; another
        # key, such as all, may hold the whole series
        interval = min(interval, _WITHIN[keys.step], key=_FINEST_FIRST.index)
    return tuple(
        NoDateGaps(column=column, interval=interval)
        for column in of_kind(table=table, kind=ColumnKind.EVENT_DATE)
    )
