from typing import TYPE_CHECKING

import polars as pl

from fryer.core.declaration import DUPLICATE, REPEAT

if TYPE_CHECKING:
    from fryer.core.declaration import Table


def number_repeats(*, table: Table, rows: pl.LazyFrame) -> pl.LazyFrame:
    # Where the source repeats keys, each cleaned row is numbered among its
    # key's, from 1 in the order read, and flagged where every column of an
    # earlier row of its key is alike, as polars compares them: a null alike
    # with a null, a NaN with a NaN, and -0.0 with 0.0. A window keeps the
    # rows in the order read, so a row's number is its place
    if not table.repeats_keys:
        return rows
    place = pl.int_range(1, pl.len() + 1, dtype=pl.Int64)
    return rows.with_columns(
        place.over(table.primary_key).alias(REPEAT),
        (place.over(list(table.columns)) > 1).alias(DUPLICATE),
    )
