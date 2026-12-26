from typing import TYPE_CHECKING

from fryer.clean.headed import scan_headed_csv
from fryer.clean.headerless import scan_headerless_csv
from fryer.clean.table import clean_table

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_configured(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a dataset that names none: its file read by its header row,
    # or by position where it has none, then cleaned as its columns declare.
    # One module, so the code hash of such a dataset follows the readers as
    # well as the cleaning
    read = (
        scan_headed_csv(path=raw.path, quotes_empty_fields=table.quotes_empty_fields)
        if table.header_row
        else scan_headerless_csv(
            path=raw.path,
            names=list(table.source_names_in(key=raw.key).values()),
        )
    )
    return clean_table(table=table, raw=read, key=raw.key)
