from typing import TYPE_CHECKING

from fryer.core.vocabulary import BoundStatistic, ColumnKind, Suite
from fryer.validate.distribution import (
    Kurtosis,
    Maximum,
    Mean,
    Median,
    Minimum,
    Skew,
    StandardDeviation,
)
from fryer.validate.kinds import kind_validators
from fryer.validate.primary_key import PrimaryKeyNotNull, PrimaryKeyUnique
from fryer.validate.registry import declared_validator
from fryer.validate.structure import ColumnsMatch, ColumnType
from fryer.validate.suites import suite_validators
from fryer.validate.values import AllowedValues

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from fryer.core.declaration import Column, Keys, Table
    from fryer.validate.drift import Drift
    from fryer.validate.validator import Validator

_BOUNDED: Mapping[BoundStatistic, type[Drift]] = {
    BoundStatistic.MEAN: Mean,
    BoundStatistic.STANDARD_DEVIATION: StandardDeviation,
    BoundStatistic.SKEW: Skew,
    BoundStatistic.KURTOSIS: Kurtosis,
    BoundStatistic.MINIMUM: Minimum,
    BoundStatistic.MAXIMUM: Maximum,
    BoundStatistic.MEDIAN: Median,
}


def table_validators(*, table: Table, keys: Keys | None) -> tuple[Validator, ...]:
    """Every validator a table's declaration attaches, with its parameters."""
    # Of the table as built, with the columns its build adds, if any
    columns, key = table.built_columns(), table.built_key()
    return (
        ColumnsMatch(columns=tuple(columns)),
        PrimaryKeyUnique(columns=key),
        PrimaryKeyNotNull(columns=key),
        *(
            validator
            for name, column in columns.items()
            for validator in _column_validators(name=name, column=column)
        ),
        *(
            validator
            for suite in table.suites
            for validator in suite_validators(
                suite=Suite(suite), table=table, keys=keys
            )
        ),
        *(declared_validator(declared=each) for each in table.validators),
    )


def _column_validators(*, name: str, column: Column) -> Iterator[Validator]:
    yield ColumnType(column=name, dtype=column.dtype)
    if column.map is not None:
        # Codes that share a label allow it once
        yield AllowedValues(
            column=name, allowed=tuple(dict.fromkeys(column.map.values()))
        )
    if column.kind is not None:
        yield from kind_validators(column=name, kind=ColumnKind(column.kind))
    for statistic, (low, high) in column.bounds.items():
        # The bounds alone, as drift settings come with declared validators
        yield _BOUNDED[BoundStatistic(statistic)](
            column=name,
            low=low,
            high=high,
            max_change=None,
            change=None,
            minimum_baseline=None,
        )
