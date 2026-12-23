from typing import TYPE_CHECKING, override

import dataframely as dy

from fryer.core.declaration import DType, Identifier
from fryer.validate.validator import (
    Check,
    ColumnNames,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

# dataframely's column types say which polars dtype holds each declared one.
# A datetime is built in UTC to the microsecond, so another unit or zone fails
_HELD_AS: Mapping[DType, dy.Column] = {
    DType.STR: dy.String(),
    DType.I64: dy.Int64(),
    DType.F64: dy.Float64(),
    DType.BOOL: dy.Bool(),
    DType.DATE: dy.Date(),
    DType.DATETIME: dy.Datetime(time_unit="us", time_zone="UTC"),
    DType.GEOMETRY: dy.Binary(),
}


class ColumnsMatch(Validator):
    # A column missing or added holds the key, so a source that changes shape
    # is noticed; their order is not judged
    name = ValidatorName.COLUMNS_MATCH

    columns: ColumnNames

    @override
    def check(self, *, subject: Subject) -> Check:
        found = subject.data.collect_schema().names()
        return Check(
            validator=self.name,
            column_name=None,
            passed=set(found) == set(self.columns),
            measured=", ".join(found),
            expected=f"the columns {', '.join(self.columns)}",
        )


class ColumnType(Validator):
    name = ValidatorName.COLUMN_TYPE

    column: Identifier
    dtype: DType

    @override
    def check(self, *, subject: Subject) -> Check:
        held_as = _HELD_AS[self.dtype]
        # Read from the schema alone, so no row is scanned
        found = subject.data.collect_schema().get(self.column)
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=found is not None and held_as.validate_dtype(found),
            # None when the column is missing, which ColumnsMatch names
            measured=None if found is None else str(found),
            expected=f"{self.dtype}, held as {held_as.dtype}",
        )


class NotNull(Validator):
    name = ValidatorName.NOT_NULL

    column: Identifier

    @override
    def check(self, *, subject: Subject) -> Check:
        # The profile counts nulls already, so a waiver re-judges with no scan
        profiled = subject.profile.columns.get(self.column)
        nulls = None if profiled is None else profiled.null_count
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=nulls == 0,
            measured=None if nulls is None else measured_text(value=nulls),
            expected="no nulls",
        )
