from typing import TYPE_CHECKING

from fryer.clean.sheet_table import read_sheet_table
from fryer.clean.table import clean_table
from fryer.core.sheet_layout import layout_of

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_spreadsheet(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a workbook that names none: the table on the sheet its
    # source names read as text by its header, then cleaned as its columns
    # declare. One module, as for a file of rows, so the code hash follows
    # the reader as well as the cleaning
    return clean_table(
        table=table,
        raw=read_sheet_table(path=raw.path, layout=layout_of(source=raw.source)),
        key=raw.key,
    )
