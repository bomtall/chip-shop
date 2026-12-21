from typing import TYPE_CHECKING

from fryer.validate.completeness import (
    NullRate,
    NullRateChange,
    RowCountBounds,
    RowCountChange,
)
from fryer.validate.dates import DateRange, Freshness, NoDateGaps, NotInTheFuture
from fryer.validate.distribution import (
    CategoryShare,
    DistinctCount,
    Kurtosis,
    Maximum,
    Mean,
    Median,
    Minimum,
    Quantile,
    Skew,
    StandardDeviation,
)
from fryer.validate.primary_key import PrimaryKeyNotNull, PrimaryKeyUnique
from fryer.validate.structure import ColumnsMatch, ColumnType, NotNull
from fryer.validate.values import AllowedValues, ValueRange

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.validate.validator import Validator, ValidatorName

# Built from the classes, so a name cannot point at the wrong validator
VALIDATORS: Mapping[ValidatorName, type[Validator]] = {
    validator.name: validator
    for validator in (
        RowCountBounds,
        ColumnsMatch,
        ColumnType,
        NotNull,
        PrimaryKeyUnique,
        PrimaryKeyNotNull,
        NullRate,
        DateRange,
        NoDateGaps,
        ValueRange,
        AllowedValues,
        Mean,
        StandardDeviation,
        Skew,
        Kurtosis,
        Minimum,
        Maximum,
        Median,
        Quantile,
        DistinctCount,
        CategoryShare,
        NotInTheFuture,
        Freshness,
        RowCountChange,
        NullRateChange,
    )
}


def load_validator(*, name: ValidatorName, params: Mapping[str, object]) -> Validator:
    # params come from a dataset's config; the validator's class checks them
    return VALIDATORS[name].model_validate(params)
