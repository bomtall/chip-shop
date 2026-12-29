from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum, auto
from types import MappingProxyType
from typing import TYPE_CHECKING, Annotated, ClassVar

from pydantic import AfterValidator, Field

from fryer.core.declaration import Identifier
from fryer.core.frozen import FrozenModel
from fryer.validate.profile import Profile

if TYPE_CHECKING:
    from collections.abc import Mapping

    import polars as pl

    from fryer.core.clock import UtcDatetime
    from fryer.core.declaration import AssetName, Key


class SubjectError(Exception):
    pass


class ValidatorName(StrEnum):
    # Never removed once used: past checks and waivers in the ledger name it
    ROW_COUNT_BOUNDS = auto()
    COLUMNS_MATCH = auto()
    COLUMN_TYPE = auto()
    NOT_NULL = auto()
    PRIMARY_KEY_UNIQUE = auto()
    PRIMARY_KEY_NOT_NULL = auto()
    NULL_RATE = auto()
    DATE_RANGE = auto()
    NO_DATE_GAPS = auto()
    VALUE_RANGE = auto()
    ALLOWED_VALUES = auto()
    MEAN = auto()
    STANDARD_DEVIATION = auto()
    SKEW = auto()
    KURTOSIS = auto()
    MINIMUM = auto()
    MAXIMUM = auto()
    MEDIAN = auto()
    QUANTILE = auto()
    DISTINCT_COUNT = auto()
    CATEGORY_SHARE = auto()
    NOT_IN_THE_FUTURE = auto()
    FRESHNESS = auto()
    ROW_COUNT_CHANGE = auto()
    NULL_RATE_CHANGE = auto()
    TEXT_FORMAT = auto()
    RAW_NOT_EMPTY = auto()
    RAW_NOT_HTML = auto()
    RAW_SIZE_CHANGE = auto()
    RAW_FIELD_COUNT = auto()
    RAW_ZIP_MEMBERS = auto()
    RAW_ZIP_FIELD_COUNT = auto()
    RAW_WORKBOOK = auto()
    ROWS_NOT_MULTIPLIED = auto()
    ROWS_NOT_LOST = auto()
    LOOKUP_KEY_UNIQUE = auto()
    TOTAL_CONSERVED = auto()
    ROWS_CONSERVED = auto()
    PUBLISHED_SHARE = auto()
    PUBLISHED_MEDIAN = auto()
    PUBLISHED_TOTAL = auto()
    PUBLISHED_MEAN = auto()
    PUBLISHED_VALUE = auto()
    PARTS_WITHIN_WHOLE = auto()


class Check(FrozenModel):
    # What every validator returns
    validator: ValidatorName
    # None for a check of the whole table, such as its row count
    column_name: str | None
    passed: bool
    # Text, as the ledger keeps it; a waiver names it, so it must not vary
    measured: str | None
    # The rule as a person reads it, for alerts and the console
    expected: str

    def finding(self) -> Finding:
        return Finding(
            validator=self.validator,
            column_name=self.column_name,
            passed=self.passed,
            measured=self.measured,
        )


class Finding(FrozenModel):
    # What a check found, as a waiver names it, without the rule's text, which
    # may name the day it was judged, as NotInTheFuture's does, so a check
    # judged again on a later day finds the same of the same rows
    validator: ValidatorName
    column_name: str | None
    passed: bool
    measured: str | None


class Baseline(FrozenModel):
    # What a key is compared with. A change between versions is judged against
    # the previous version alone, since neighbouring keys may differ in size
    # where one key's versions should not; None until the key is first published
    previous: Profile | None
    # Other keys of the asset, such as the last twelve months; empty at first
    neighbours: tuple[Profile, ...]

    def profiles(self) -> tuple[Profile, ...]:
        # Drift judges the previous version and the neighbours alike
        if self.previous is None:
            return self.neighbours
        return (self.previous, *self.neighbours)


@dataclass(frozen=True, kw_only=True)
class Subject:
    # What a validator judges: one built key, unpublished until it passes
    asset: AssetName
    key: Key
    # Scanned only by validators that need the rows; most read the profile alone
    data: pl.LazyFrame
    # What the key was built from, by asset, as its build read them, so a
    # derived key can be reconciled with its inputs; empty for a key built
    # from raw, which no reconciliation judges
    inputs: Mapping[AssetName, pl.LazyFrame]
    profile: Profile
    baseline: Baseline
    # When the key is judged, from the runner's Clock and stored with the run,
    # so re-judging from a stored profile later gives the same answer; no
    # validator reads the clock itself
    judged_at: UtcDatetime

    def __post_init__(self) -> None:
        # Validators judge by the day in UTC, which a time in another zone or
        # without one would move; the zone, as a Clock gives, not the offset
        zone = self.judged_at.tzinfo
        if zone is None or zone.utcoffset(None) != timedelta(0):
            msg = f"a key is judged at a time in UTC, but {self.judged_at} is not"
            raise SubjectError(msg)


# The inputs of a key built from raw by the config-driven build, which reads
# no table to reconcile with
NO_INPUTS: Mapping[AssetName, pl.LazyFrame] = MappingProxyType({})


def measured_text(*, value: float) -> str:
    # repr gives the shortest text that reads back as the same number
    return repr(value)


def _distinct(names: tuple[str, ...]) -> tuple[str, ...]:
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        msg = f"names {', '.join(repeated)} more than once"
        raise ValueError(msg)
    return names


# The columns a validator judges together, such as a primary key's
ColumnNames = Annotated[
    tuple[Identifier, ...], Field(min_length=1), AfterValidator(_distinct)
]
# The values a column may hold, such as a property type's
TextValues = Annotated[tuple[str, ...], Field(min_length=1), AfterValidator(_distinct)]


class Validator(FrozenModel, ABC):
    # Each validator is a class whose fields are its parameters, so a dataset's
    # config is checked against them when it loads, not when the validator runs
    name: ClassVar[ValidatorName]

    @abstractmethod
    def check(self, *, subject: Subject) -> Check: ...
