from typing import TYPE_CHECKING

from fryer.clean.ons_time_series import scan_time_series
from fryer.clean.table import clean_table

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_time_series(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of an ONS time series dataset that names none: its file read
    # as a row per value, then cleaned as its columns declare. One module, as
    # for a file of rows, so the code hash follows the reader as well as the
    # cleaning
    return clean_table(
        table=table,
        raw=scan_time_series(
            path=raw.path, quotes_empty_fields=table.quotes_empty_fields
        ),
        key=raw.key,
    )
