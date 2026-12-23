from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.written import written_fields

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Table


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
    # From a source that quotes every field, an unquoted empty one is missing
    return written_fields(
        raw=raw,
        names=names,
        reason=(
            f"a row has fewer than the {len(names)} fields declared, or one not quoted"
        ),
    )
