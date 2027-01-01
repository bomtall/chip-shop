from typing import Annotated, override

import polars as pl
from pydantic import Field

from fryer.core.declaration import Identifier
from fryer.validate.published import Conditions, by_column, matching
from fryer.validate.validator import (
    Check,
    ColumnNames,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

# A whole and its parts held in one key, as the World and its economies are:
# in each group of the key, as each year, the parts' total of a column is
# never above the whole's by more than the tolerance given, so a row counted
# as a part that is a whole of its own, as a region taken for a country, is
# held; none for wholes of whole numbers, and a little for those of
# fractions, whose sums differ from their whole in the last bits of a double

Written = Annotated[Conditions, Field(min_length=1)]


class PartsWithinWhole(Validator):
    name = ValidatorName.PARTS_WITHIN_WHOLE

    column: Identifier
    by: ColumnNames
    parts: Written
    whole: Written
    # 0 where a declaration gives none, the exact check every declaration
    # before the tolerance meant, so each of them loads and checks as it did
    tolerance: float = Field(default=0, ge=0)

    @override
    def check(self, *, subject: Subject) -> Check:
        over = self._groups_over(data=subject.data)
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=over == 0,
            measured=None if over is None else measured_text(value=over),
            expected=(
                f"no {', '.join(self.by)} whose total of {self.column} where"
                f" {_written(conditions=self.parts)} is above that where"
                f" {_written(conditions=self.whole)} by more than {self.tolerance:g}"
            ),
        )

    def _groups_over(self, *, data: pl.LazyFrame) -> int | None:
        # The groups whose parts add up to more than their whole, of those
        # that hold a whole. None of a column missing or not a number, or of
        # no group with a whole, which is a config fix
        schema = data.collect_schema()
        named = {
            self.column,
            *self.by,
            *(condition.column for condition in (*self.parts, *self.whole)),
        }
        if not named <= set(schema.names()) or not schema[self.column].is_numeric():
            return None
        value = pl.col(self.column)
        whole = value.filter(matching(conditions=self.whole))
        judged, over = (
            data.group_by(*self.by)
            .agg(
                parts=value.filter(matching(conditions=self.parts)).sum(),
                whole=whole.sum(),
                wholes=whole.count(),
            )
            .filter(pl.col("wholes") > 0)
            .select(
                pl.len(), (pl.col("parts") > pl.col("whole") + self.tolerance).sum()
            )
            .collect(engine="streaming")
            .row(0)
        )
        return over if judged else None


def _written(*, conditions: Conditions) -> str:
    # As matching reads them: the values given for one column, any of them,
    # and each column given, all of them, in the order the declaration gives
    return " and ".join(
        f"{column}={' or '.join(each)}"
        for column, each in by_column(conditions=conditions).items()
    )
