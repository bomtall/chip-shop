from typing import TYPE_CHECKING

from fryer.clean.headerless import scan_headerless_csv
from fryer.clean.table import clean_table

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import Table


def build_configured(*, table: Table, raw: Path) -> pl.LazyFrame:
    # The build of a dataset that names none: its file read by position, then
    # cleaned as its columns declare. One module, so the code hash of such a
    # dataset follows the reader as well as the cleaning
    return clean_table(table=table, raw=scan_headerless_csv(path=raw, table=table))
