from abc import abstractmethod
from typing import override

import polars as pl
from pydantic import Field

from fryer.core.declaration import AssetName, Identifier
from fryer.validate.drift import Change, MaxChange, change_text, within_change
from fryer.validate.primary_key import repeated_key_rows
from fryer.validate.validator import (
    Check,
    ColumnNames,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

# A derived key is judged against the inputs its build read, by asset, as
# Subject.inputs gives them. An input the key did not read, or a column it
# lacks, is measured as nothing and fails, since that is a config fix


class RowsNotMultiplied(Validator):
    # A join to a lookup that holds a key twice gives a row of the driving
    # input twice, so the key has more rows than the input it was built from
    name = ValidatorName.ROWS_NOT_MULTIPLIED

    driving: AssetName

    @override
    def check(self, *, subject: Subject) -> Check:
        driving = _rows(subject=subject, asset=self.driving)
        rows = subject.profile.row_count
        return Check(
            validator=self.name,
            column_name=None,
            passed=driving is not None and rows <= driving,
            measured=None if driving is None else measured_text(value=rows),
            expected=(
                f"at most as many rows as {self.driving} has"
                if driving is None
                else f"at most {driving} rows, as {self.driving} has"
            ),
        )


class RowsNotLost(Validator):
    # An inner join drops a row of the driving input that the lookup lacks,
    # as a postcode the directory does not hold yet; a few may be expected
    name = ValidatorName.ROWS_NOT_LOST

    driving: AssetName
    max_loss: float = Field(ge=0, le=1)

    @override
    def check(self, *, subject: Subject) -> Check:
        driving = _rows(subject=subject, asset=self.driving)
        lost = (
            None
            if driving is None
            else _lost_share(rows=subject.profile.row_count, driving=driving)
        )
        return Check(
            validator=self.name,
            column_name=None,
            passed=lost is not None and lost <= self.max_loss,
            measured=None if lost is None else measured_text(value=lost),
            expected=(
                f"at most {measured_text(value=self.max_loss)} of the rows of"
                f" {self.driving} lost"
            ),
        )


def _lost_share(*, rows: int, driving: int) -> float:
    # An empty input has nothing to lose; more rows than it lose none, which
    # RowsNotMultiplied judges
    return max(driving - rows, 0) / driving if driving else 0.0


class LookupKeyUnique(Validator):
    # The cause of a multiplied join, judged on the lookup side, so an
    # aggregate that hides the extra rows is held too
    name = ValidatorName.LOOKUP_KEY_UNIQUE

    lookup: AssetName
    columns: ColumnNames

    @override
    def check(self, *, subject: Subject) -> Check:
        data = subject.inputs.get(self.lookup)
        repeated = (
            _streamed(
                query=repeated_key_rows(
                    # A join never matches a null key, so a lookup row with
                    # one cannot multiply a row however often it is there
                    data=data.drop_nulls(subset=list(self.columns)),
                    columns=self.columns,
                )
            )
            if data is not None
            and set(self.columns) <= set(data.collect_schema().names())
            else None
        )
        return Check(
            validator=self.name,
            column_name=None,
            passed=repeated == 0,
            measured=None if repeated is None else measured_text(value=repeated),
            expected=(
                f"no two rows of {self.lookup} with the same join key"
                f" ({', '.join(self.columns)})"
            ),
        )


class _Conserved(Validator):
    """Judge a column's total in the key against a total of one input.

    Totals are of whole numbers alone, so they are exact and measured the
    same whatever order the threads add them in; a column of another type is
    measured as nothing.
    """

    column: Identifier
    base: AssetName
    max_change: MaxChange
    change: Change

    @abstractmethod
    def _base_total(self, *, base: pl.LazyFrame) -> int | None:
        """Read the input's total, or None when it has no such column."""

    @abstractmethod
    def _of_base(self) -> str:
        """Name what the total is compared with, as a person reads it."""

    @override
    def check(self, *, subject: Subject) -> Check:
        total = _total(data=subject.data, column=self.column)
        base = subject.inputs.get(self.base)
        centre = None if base is None else self._base_total(base=base)
        if centre is None:
            expected = f"total the same as {self._of_base()}"
        else:
            changed = change_text(
                centre=centre, change=self.change, max_change=self.max_change
            )
            expected = f"total {changed}, {self._of_base()}"
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=(
                total is not None
                and centre is not None
                and within_change(
                    value=total,
                    centre=centre,
                    change=self.change,
                    max_change=self.max_change,
                )
            ),
            measured=(
                None if total is None or centre is None else measured_text(value=total)
            ),
            expected=expected,
        )


class TotalConserved(_Conserved):
    # An aggregate sums back to its base table, as each area's sales add up
    # to the prices paid
    name = ValidatorName.TOTAL_CONSERVED

    base_column: Identifier

    @override
    def _base_total(self, *, base: pl.LazyFrame) -> int | None:
        return _total(data=base, column=self.base_column)

    @override
    def _of_base(self) -> str:
        return f"the total of {self.base_column} in {self.base}"


class RowsConserved(_Conserved):
    # A count per group adds up to the base table's rows, which a join that
    # multiplied or dropped them before the count would not
    name = ValidatorName.ROWS_CONSERVED

    @override
    def _base_total(self, *, base: pl.LazyFrame) -> int:
        return _row_count(data=base)

    @override
    def _of_base(self) -> str:
        return f"the rows of {self.base}"


def _rows(*, subject: Subject, asset: AssetName) -> int | None:
    data = subject.inputs.get(asset)
    return None if data is None else _row_count(data=data)


def _row_count(*, data: pl.LazyFrame) -> int:
    return _streamed(query=data.select(pl.len()))


def _total(*, data: pl.LazyFrame, column: str) -> int | None:
    # Summed as Int128, which holds any column's values and far more rows of
    # them than a table has, since polars sums a column in its own type and
    # wraps a total that overflows it
    dtype = data.collect_schema().get(column)
    if dtype is None or not dtype.is_integer():
        return None
    return _streamed(query=data.select(pl.col(column).cast(pl.Int128).sum()))


def _streamed(*, query: pl.LazyFrame) -> int:
    # An aggregate on the streaming engine, so no input is held in memory
    return query.collect(engine="streaming").item()
