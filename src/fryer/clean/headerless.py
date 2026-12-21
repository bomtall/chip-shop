from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.refuse import refuse_rows

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Table

# A quoted field with nothing in it holds no value
EMPTY = ""


def scan_headerless_csv(*, path: Path, table: Table) -> pl.LazyFrame:
    # A file with no header row names nothing, so its fields are the declared
    # columns by position. Every field is read as text, for clean_table to cast,
    # and a row with more fields than are declared fails the build
    names = list(table.source_names().values())
    raw = pl.scan_csv(
        path,
        has_header=False,
        schema=dict.fromkeys(names, pl.String),
        # Padded, as later rows are, so a short first row is refused as they are
        missing_columns="insert",
        # A path is a file, never a pattern that could read other files too
        glob=False,
    )
    # Polars pads a short row with nulls, and reads an unquoted empty field as
    # one too, while a quoted empty field stays text. So, from a source that
    # quotes every field, a null is a field missing from its row, and fails the
    # build rather than becoming a value nobody wrote
    missing = pl.any_horizontal(pl.col(names).is_null())
    reason = pl.lit(
        f"a row has fewer than the {len(names)} fields declared, or one not quoted"
    )
    return raw.select(
        refuse_rows(where=missing, reason=reason, value=_empty_is_null(name=name))
        for name in names
    )


def _empty_is_null(*, name: str) -> pl.Expr:
    text = pl.col(name)
    return pl.when(text != EMPTY).then(text).alias(name)
