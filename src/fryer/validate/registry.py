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
from fryer.validate.formats import TextFormat
from fryer.validate.parts import PartsWithinWhole
from fryer.validate.primary_key import PrimaryKeyNotNull, PrimaryKeyUnique
from fryer.validate.published import (
    PublishedMean,
    PublishedMedian,
    PublishedShare,
    PublishedTotal,
    PublishedValue,
)
from fryer.validate.raw_checks import (
    RawFieldCount,
    RawNotEmpty,
    RawNotHtml,
    RawSizeChange,
)
from fryer.validate.raw_workbook import RawWorkbook
from fryer.validate.raw_zip import RawZipFieldCount, RawZipMembers
from fryer.validate.reconciliation import (
    LookupKeyUnique,
    RowsConserved,
    RowsNotLost,
    RowsNotMultiplied,
    TotalConserved,
)
from fryer.validate.structure import ColumnsMatch, ColumnType, NotNull
from fryer.validate.validator import ValidatorName
from fryer.validate.values import AllowedValues, ValueRange

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import DeclaredValidator
    from fryer.validate.raw import RawValidator
    from fryer.validate.validator import Validator


class RegistryError(Exception):
    pass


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
        TextFormat,
        RowsNotMultiplied,
        RowsNotLost,
        LookupKeyUnique,
        TotalConserved,
        RowsConserved,
        PublishedShare,
        PublishedMedian,
        PublishedTotal,
        PublishedMean,
        PublishedValue,
        PartsWithinWhole,
    )
}


# A raw file's validators share the names, so a check of either fits the
# ledger's one table of checks, but judge bytes, not a built key
RAW_VALIDATORS: Mapping[ValidatorName, type[RawValidator]] = {
    validator.name: validator
    for validator in (
        RawNotEmpty,
        RawNotHtml,
        RawSizeChange,
        RawFieldCount,
        RawZipMembers,
        RawZipFieldCount,
        RawWorkbook,
    )
}


def load_validator(*, name: ValidatorName, params: Mapping[str, object]) -> Validator:
    if name in RAW_VALIDATORS:
        msg = f"{name} judges a raw download, not a built key"
        raise RegistryError(msg)
    # params come from a dataset's config; the validator's class checks them
    return VALIDATORS[name].model_validate(params)


def declared_validator(*, declared: DeclaredValidator) -> Validator:
    # A declaration names a validator as text, so a name that is none is
    # refused here, and parameters its class does not take by pydantic
    if declared.name not in VALIDATORS:
        msg = (
            f"{declared.name} is not a validator of a built key:"
            f" {', '.join(sorted(VALIDATORS))}"
        )
        raise RegistryError(msg)
    return load_validator(name=ValidatorName(declared.name), params=declared.params)
