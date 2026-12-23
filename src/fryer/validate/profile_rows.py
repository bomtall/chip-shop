from collections import Counter
from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING

from pydantic import ValidationError

from fryer.store.ledger import EPOCH, MICROSECOND
from fryer.store.ledger_export import ProfileRow
from fryer.validate.profile import (
    ColumnProfile,
    FlagProfile,
    GeometryProfile,
    IdentifierProfile,
    Moments,
    NumberProfile,
    Profile,
    ProfileError,
    TextProfile,
    TimeProfile,
    rows_counted,
)
from fryer.validate.sketch import QuantileSketch

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime

    from fryer.core.ids import ContentHash


class ProfileRowsError(ProfileError):
    # A profile, so a key whose profile cannot be stored or read back fails
    # where profiling it would
    pass


class Statistic(StrEnum):
    # What a stored profile row holds, one field of a column's profile each
    COUNT = auto()
    NULL_COUNT = auto()
    NON_FINITE_COUNT = auto()
    MINIMUM = auto()
    MAXIMUM = auto()
    MEAN = auto()
    M2 = auto()
    M3 = auto()
    M4 = auto()
    RELATIVE_ERROR = auto()
    ZERO_COUNT = auto()
    # A sketch's bucket, its index the row's category
    POSITIVE_BUCKET = auto()
    NEGATIVE_BUCKET = auto()
    EARLIEST = auto()
    LATEST = auto()
    DISTINCT_COUNT = auto()
    SHORTEST = auto()
    LONGEST = auto()
    # How many values a fixed set counts, so a set of none is told from free text
    VALUES_COUNTED = auto()
    # One value's count, the value the row's category
    VALUE_COUNT = auto()
    TRUE_COUNT = auto()
    # A shape's sizes in bytes
    SMALLEST = auto()
    LARGEST = auto()
    # A stored value is a float, which rounds a whole number above 2 ** 53, such
    # as a large identifier or a time in microseconds; the remainder is what the
    # rounding took off, small enough to be exact, so the two give it back
    MINIMUM_REMAINDER = auto()
    MAXIMUM_REMAINDER = auto()
    EARLIEST_REMAINDER = auto()
    LATEST_REMAINDER = auto()


def profile_rows(*, content: ContentHash, profile: Profile) -> tuple[ProfileRow, ...]:
    # The row count is every column's values and nulls, so it needs no row
    if not profile.columns:
        msg = f"the profile of {content} has no column to keep its row count in"
        raise ProfileRowsError(msg)
    return tuple(
        ProfileRow(
            content_hash=content,
            column_name=name,
            statistic=field.statistic,
            category=field.category,
            value=field.value,
        )
        for name, column in profile.columns.items()
        for field in _fields(column=column)
    )


def profile_of(*, rows: Sequence[ProfileRow]) -> Profile:
    contents = sorted({row.content_hash for row in rows})
    if len(contents) != 1:
        msg = f"a stored profile is of one object, but these rows are of {contents}"
        raise ProfileRowsError(msg)
    content = contents[0]
    by_column: dict[str, list[ProfileRow]] = {}
    for row in rows:
        by_column.setdefault(row.column_name, []).append(row)
    try:
        columns = {
            name: _column(stored=_Stored(column=name, rows=column_rows))
            for name, column_rows in by_column.items()
        }
        first = next(iter(columns.values()))
        profile = Profile(row_count=rows_counted(column=first), columns=columns)
    except ValidationError as error:
        msg = f"the stored profile of {content} is not a profile: {error}"
        raise ProfileRowsError(msg) from error
    # Written back and compared, so a row the profile has no place for, or a
    # value that does not read back as itself, is refused, not dropped
    if Counter(profile_rows(content=content, profile=profile)) != Counter(rows):
        msg = f"the stored profile of {content} holds rows no profile writes"
        raise ProfileRowsError(msg)
    return profile


@dataclass(frozen=True, kw_only=True)
class _Field:
    # One stored row before it names its object and column
    statistic: Statistic
    category: str | None
    value: float | None


def _fields(*, column: ColumnProfile) -> list[_Field]:
    counts = [
        _plain(statistic=Statistic.COUNT, value=column.count),
        _plain(statistic=Statistic.NULL_COUNT, value=column.null_count),
    ]
    match column:
        case NumberProfile():
            return counts + _number_fields(column=column)
        case IdentifierProfile():
            minimum, maximum = column.minimum, column.maximum
            return [
                *counts,
                *_whole(statistic=Statistic.MINIMUM, value=minimum),
                *_whole(statistic=Statistic.MAXIMUM, value=maximum),
            ]
        case TimeProfile():
            earliest, latest = column.earliest, column.latest
            return [
                *counts,
                *_whole(statistic=Statistic.EARLIEST, value=_micros(time=earliest)),
                *_whole(statistic=Statistic.LATEST, value=_micros(time=latest)),
            ]
        case TextProfile():
            return counts + _text_fields(column=column)
        case GeometryProfile():
            return [
                *counts,
                _plain(statistic=Statistic.SMALLEST, value=column.smallest),
                _plain(statistic=Statistic.LARGEST, value=column.largest),
            ]
        case _:  # FlagProfile
            true_count = _plain(statistic=Statistic.TRUE_COUNT, value=column.true_count)
            return [*counts, true_count]


def _number_fields(*, column: NumberProfile) -> list[_Field]:
    moments = column.moments
    sketch = column.sketch
    return [
        _plain(statistic=Statistic.NON_FINITE_COUNT, value=column.non_finite_count),
        _plain(statistic=Statistic.MINIMUM, value=column.minimum),
        _plain(statistic=Statistic.MAXIMUM, value=column.maximum),
        _plain(
            statistic=Statistic.MEAN, value=None if moments is None else moments.mean
        ),
        _plain(statistic=Statistic.M2, value=None if moments is None else moments.m2),
        _plain(statistic=Statistic.M3, value=None if moments is None else moments.m3),
        _plain(statistic=Statistic.M4, value=None if moments is None else moments.m4),
        _plain(statistic=Statistic.RELATIVE_ERROR, value=sketch.relative_error),
        _plain(statistic=Statistic.ZERO_COUNT, value=sketch.zero_count),
        *_categories(statistic=Statistic.POSITIVE_BUCKET, counts=sketch.positive),
        *_categories(statistic=Statistic.NEGATIVE_BUCKET, counts=sketch.negative),
    ]


def _text_fields(*, column: TextProfile) -> list[_Field]:
    fields = [
        _plain(statistic=Statistic.DISTINCT_COUNT, value=column.distinct_count),
        _plain(statistic=Statistic.SHORTEST, value=column.shortest),
        _plain(statistic=Statistic.LONGEST, value=column.longest),
    ]
    if column.counts is None:
        return fields
    return [
        *fields,
        _plain(statistic=Statistic.VALUES_COUNTED, value=len(column.counts)),
        *_categories(statistic=Statistic.VALUE_COUNT, counts=column.counts),
    ]


def _plain(*, statistic: Statistic, value: float | None) -> _Field:
    return _Field(statistic=statistic, category=None, value=value)


def _categories(
    *, statistic: Statistic, counts: Mapping[int, int] | Mapping[str, int]
) -> list[_Field]:
    return [
        _Field(statistic=statistic, category=str(category), value=count)
        for category, count in counts.items()
    ]


def _whole(*, statistic: Statistic, value: int | None) -> list[_Field]:
    remainder = _REMAINDERS[statistic]
    if value is None:
        return [
            _plain(statistic=statistic, value=None),
            _plain(statistic=remainder, value=None),
        ]
    rounded = float(value)
    return [
        _plain(statistic=statistic, value=rounded),
        _plain(statistic=remainder, value=value - int(rounded)),
    ]


_REMAINDERS: Mapping[Statistic, Statistic] = {
    Statistic.MINIMUM: Statistic.MINIMUM_REMAINDER,
    Statistic.MAXIMUM: Statistic.MAXIMUM_REMAINDER,
    Statistic.EARLIEST: Statistic.EARLIEST_REMAINDER,
    Statistic.LATEST: Statistic.LATEST_REMAINDER,
}


def _micros(*, time: datetime | None) -> int | None:
    return None if time is None else (time - EPOCH) // MICROSECOND


def _time(*, micros: int | None) -> datetime | None:
    return None if micros is None else EPOCH + micros * MICROSECOND


class _Stored:
    # One column's stored rows, read back by statistic
    def __init__(self, *, column: str, rows: Sequence[ProfileRow]) -> None:
        self.column = column
        self._values: dict[tuple[Statistic, str | None], float | None] = {}
        for row in rows:
            if row.statistic not in Statistic:
                msg = f"{column} has a statistic {row.statistic!r} no profile holds"
                raise ProfileRowsError(msg)
            self._values[Statistic(row.statistic), row.category] = row.value

    def has(self, *, statistic: Statistic) -> bool:
        return (statistic, None) in self._values

    def optional(self, *, statistic: Statistic) -> float | None:
        if not self.has(statistic=statistic):
            msg = f"{self.column} has no {statistic} stored"
            raise ProfileRowsError(msg)
        return self._values[statistic, None]

    def real(self, *, statistic: Statistic) -> float:
        value = self.optional(statistic=statistic)
        if value is None:
            msg = f"{self.column} has no value for its {statistic}"
            raise ProfileRowsError(msg)
        return value

    def count(self, *, statistic: Statistic) -> int:
        return self._integer(value=self.real(statistic=statistic))

    def whole(self, *, statistic: Statistic) -> int | None:
        value = self.optional(statistic=statistic)
        if value is None:
            return None
        if statistic not in _REMAINDERS:
            return self._integer(value=value)
        remainder = self.real(statistic=_REMAINDERS[statistic])
        return self._integer(value=value) + self._integer(value=remainder)

    def counts(self, *, statistic: Statistic) -> dict[str, int]:
        return {
            category: self._integer(value=value)
            for (stored, category), value in self._values.items()
            if stored is statistic and category is not None and value is not None
        }

    def _integer(self, *, value: float) -> int:
        if not value.is_integer():
            msg = f"{self.column} holds {value} where a whole number belongs"
            raise ProfileRowsError(msg)
        return int(value)


def _column(*, stored: _Stored) -> ColumnProfile:
    # Each kind holds a statistic no other holds, which tells them apart
    count = stored.count(statistic=Statistic.COUNT)
    null_count = stored.count(statistic=Statistic.NULL_COUNT)
    if stored.has(statistic=Statistic.NON_FINITE_COUNT):
        return _number(stored=stored, count=count, null_count=null_count)
    if stored.has(statistic=Statistic.EARLIEST):
        return TimeProfile(
            count=count,
            null_count=null_count,
            earliest=_time(micros=stored.whole(statistic=Statistic.EARLIEST)),
            latest=_time(micros=stored.whole(statistic=Statistic.LATEST)),
        )
    if stored.has(statistic=Statistic.DISTINCT_COUNT):
        counted = stored.has(statistic=Statistic.VALUES_COUNTED)
        return TextProfile(
            count=count,
            null_count=null_count,
            distinct_count=stored.whole(statistic=Statistic.DISTINCT_COUNT),
            shortest=stored.whole(statistic=Statistic.SHORTEST),
            longest=stored.whole(statistic=Statistic.LONGEST),
            counts=stored.counts(statistic=Statistic.VALUE_COUNT) if counted else None,
        )
    if stored.has(statistic=Statistic.SMALLEST):
        return GeometryProfile(
            count=count,
            null_count=null_count,
            smallest=stored.whole(statistic=Statistic.SMALLEST),
            largest=stored.whole(statistic=Statistic.LARGEST),
        )
    if stored.has(statistic=Statistic.TRUE_COUNT):
        return FlagProfile(
            count=count,
            null_count=null_count,
            true_count=stored.count(statistic=Statistic.TRUE_COUNT),
        )
    return IdentifierProfile(
        count=count,
        null_count=null_count,
        minimum=stored.whole(statistic=Statistic.MINIMUM),
        maximum=stored.whole(statistic=Statistic.MAXIMUM),
    )


def _number(*, stored: _Stored, count: int, null_count: int) -> NumberProfile:
    mean = stored.optional(statistic=Statistic.MEAN)
    moments = (
        None
        if mean is None
        else Moments(
            mean=mean,
            m2=stored.real(statistic=Statistic.M2),
            m3=stored.real(statistic=Statistic.M3),
            m4=stored.real(statistic=Statistic.M4),
        )
    )
    return NumberProfile(
        count=count,
        null_count=null_count,
        non_finite_count=stored.count(statistic=Statistic.NON_FINITE_COUNT),
        minimum=stored.optional(statistic=Statistic.MINIMUM),
        maximum=stored.optional(statistic=Statistic.MAXIMUM),
        moments=moments,
        sketch=QuantileSketch(
            relative_error=stored.real(statistic=Statistic.RELATIVE_ERROR),
            positive=_buckets(stored=stored, statistic=Statistic.POSITIVE_BUCKET),
            negative=_buckets(stored=stored, statistic=Statistic.NEGATIVE_BUCKET),
            zero_count=stored.count(statistic=Statistic.ZERO_COUNT),
        ),
    )


def _buckets(*, stored: _Stored, statistic: Statistic) -> dict[int, int]:
    counts = stored.counts(statistic=statistic)
    try:
        return {int(index): count for index, count in counts.items()}
    except ValueError as error:
        msg = f"{stored.column} has a sketch bucket not named by a whole number"
        raise ProfileRowsError(msg) from error
