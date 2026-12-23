from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.written import empty_is_null, written_fields

if TYPE_CHECKING:
    from pathlib import Path


def scan_headed_csv(*, path: Path, quotes_empty_fields: bool) -> pl.LazyFrame:
    # A file whose first row names its columns, read by those names, so
    # clean_table refuses a column missing or not declared before a row is
    # read. Every field is read as text, for clean_table to cast, and a row
    # with more fields than the header names fails the build
    raw = pl.scan_csv(
        path,
        has_header=True,
        infer_schema=False,
        # Padded, as later rows are, so a short first row is read as they are
        missing_columns="insert",
        # A path is a file, never a pattern that could read other files too
        glob=False,
    )
    names = raw.collect_schema().names()
    if not quotes_empty_fields:
        # A short row is padded with nulls, so a file cut off mid-row is the
        # raw validators' to catch, as they judge every download before it is
        # built
        return raw.select(empty_is_null(name=name) for name in names)
    # A short row and an empty field not quoted read alike, so a source that
    # quotes every field it leaves empty has one go missing in either
    return written_fields(
        raw=raw,
        names=names,
        reason=(
            f"a row has fewer than the {len(names)} fields its header names, or an"
            " empty one not quoted"
        ),
    )
