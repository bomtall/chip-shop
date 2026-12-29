from functools import reduce
from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

# How an aggregate of several inputs sets their figures side by side: a row
# for each place and period any of them gives a figure for, each figure as
# its input gives it


def side_by_side(*, frames: Sequence[pl.LazyFrame], on: Sequence[str]) -> pl.LazyFrame:
    return reduce(
        lambda left, right: left.join(right, on=list(on), how="full", coalesce=True),
        frames,
    )


def with_names(
    *, valued: pl.LazyFrame, names: Iterable[pl.LazyFrame], on: str
) -> pl.LazyFrame:
    # Each code's name as the inputs name it, so one that an input named
    # another way would give its code two rows, which its primary key refuses
    return valued.join(pl.concat(list(names)).unique(), on=on, how="left")
