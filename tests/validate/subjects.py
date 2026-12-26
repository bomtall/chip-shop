from dataclasses import replace
from datetime import UTC, date, datetime

import polars as pl

from fryer.validate.profiler import profile_data
from fryer.validate.validator import NO_INPUTS, Baseline, Subject

# A clean built key of synthetic sales, holding every declared dtype
SALES = pl.DataFrame(
    {
        "sale_id": [1, 2, 3],
        "price": [100.0, 250.5, 99.0],
        "sold_on": [date(2024, 1, 31), date(2024, 2, 1), date(2024, 3, 1)],
        "street": ["High Street", "Mill Lane", "Church Road"],
        "new_build": [True, False, False],
        "recorded_at": [datetime(2024, 4, 1, 9, 30, tzinfo=UTC)] * 3,
    }
)

# The first version of a key, with nothing yet to compare it with
NO_BASELINE = Baseline(previous=None, neighbours=())
# The morning after the latest date in SALES
JUDGED_AT = datetime(2024, 4, 2, 6, 0, tzinfo=UTC)


def subject_of(*, data: pl.DataFrame) -> Subject:
    identifiers = frozenset({"sale_id"} & set(data.columns))
    return Subject(
        asset="example.sales",
        key="2024",
        data=data.lazy(),
        inputs=NO_INPUTS,
        profile=profile_data(data=data.lazy(), identifiers=identifiers),
        baseline=NO_BASELINE,
        judged_at=JUDGED_AT,
    )


def with_nulls(
    *, data: pl.DataFrame, columns: tuple[str, ...], row: int
) -> pl.DataFrame:
    # One row's values made null, as a corrupted build would leave them
    kept = pl.int_range(pl.len()) != row
    return data.with_columns(
        pl.when(kept).then(pl.col(name)).alias(name) for name in columns
    )


def without_rows(*, subject: Subject) -> Subject:
    # The rows taken away and the profile kept, as re-judging from a stored
    # profile would see them, so a check that still measures read the profile
    return replace(subject, data=subject.data.clear())
