from typing import TYPE_CHECKING, override

import polars as pl

from fryer.validate.validator import (
    Check,
    ColumnNames,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

if TYPE_CHECKING:
    from collections.abc import Callable


class PrimaryKeyUnique(Validator):
    name = ValidatorName.PRIMARY_KEY_UNIQUE

    columns: ColumnNames

    @override
    def check(self, *, subject: Subject) -> Check:
        # A struct of the key, so a key column named rows cannot clash with the count
        key = pl.struct(self.columns).alias("key")
        rows = pl.col("rows")
        return _counted_check(
            validator=self.name,
            subject=subject,
            columns=self.columns,
            count=lambda data: (
                data.group_by(key)
                .agg(pl.len().alias("rows"))
                .select(rows.filter(rows > 1).sum())
            ),
            expected="no two rows with the same primary key",
        )


class PrimaryKeyNotNull(Validator):
    name = ValidatorName.PRIMARY_KEY_NOT_NULL

    columns: ColumnNames

    @override
    def check(self, *, subject: Subject) -> Check:
        # Rows, not nulls, so a row null in two key columns counts once
        return _counted_check(
            validator=self.name,
            subject=subject,
            columns=self.columns,
            count=lambda data: data.select(
                pl.any_horizontal(pl.col(*self.columns).is_null()).sum()
            ),
            expected="no row with a null in its primary key",
        )


def _counted_check(
    *,
    validator: ValidatorName,
    subject: Subject,
    columns: ColumnNames,
    count: Callable[[pl.LazyFrame], pl.LazyFrame],
    expected: str,
) -> Check:
    # A key column missing is measured as None, which ColumnsMatch names
    present = set(columns) <= subject.data.collect_schema().keys()
    # An aggregate on the streaming engine, so the table is never held in memory
    found = count(subject.data).collect(engine="streaming").item() if present else None
    return Check(
        validator=validator,
        column_name=None,
        passed=found == 0,
        measured=None if found is None else measured_text(value=found),
        expected=f"{expected} ({', '.join(columns)})",
    )
