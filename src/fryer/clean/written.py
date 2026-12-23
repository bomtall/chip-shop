from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.refuse import refuse_rows

if TYPE_CHECKING:
    from collections.abc import Sequence

# A quoted field with nothing in it holds no value
EMPTY = ""


def written_fields(
    *, raw: pl.LazyFrame, names: Sequence[str], reason: str
) -> pl.LazyFrame:
    # Polars pads a short row with nulls, and reads an unquoted empty field as
    # one too, while a quoted empty field stays text. So a null is a field
    # missing from its row, and fails the build rather than becoming a value
    # nobody wrote; a quoted empty field is the null the source wrote
    missing = pl.any_horizontal(pl.col(names).is_null())
    return raw.select(
        refuse_rows(
            where=missing, reason=pl.lit(reason), value=empty_is_null(name=name)
        )
        for name in names
    )


def empty_is_null(*, name: str) -> pl.Expr:
    text = pl.col(name)
    return pl.when(text != EMPTY).then(text).alias(name)
