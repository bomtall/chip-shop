from typing import TYPE_CHECKING

from fryer.clean.keyless_rows import keyless_rows, keyless_subtotals
from fryer.clean.period_cells import period_cells
from fryer.clean.sheet_periods import period_rows
from fryer.clean.sheet_table import read_sheet_table
from fryer.clean.table import clean_table
from fryer.core.sheet_layout import (
    keyless_rows_of,
    keyless_subtotals_of,
    layout_of,
    period_cells_of,
    period_columns_of,
)

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_spreadsheet(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a workbook that names none: the table on the sheet its
    # source names read as text by its header, less the subtotals that name
    # no key where its source counts them, each cell of a column of periods as
    # the period it names where its source says, as a row for each id and
    # period where its source says its periods are columns, less the rows that
    # name no key and carry nothing where its source counts them, then cleaned
    # as its columns declare. One module, as for a file of rows, so the code
    # hash follows the reader as well as the cleaning
    read = read_sheet_table(path=raw.path, layout=layout_of(source=raw.source))
    period_columns = period_columns_of(source=raw.source)
    subtotals = keyless_subtotals_of(source=raw.source)
    if subtotals is not None:
        read = keyless_subtotals(
            table=table, raw=read, count=subtotals, period_columns=period_columns
        )
    periods = period_cells_of(source=raw.source)
    if periods is not None:
        read = period_cells(table=table, raw=read, column=periods)
    if period_columns:
        read = period_rows(table=table, raw=read)
    keyless = keyless_rows_of(source=raw.source)
    if keyless is not None:
        read = keyless_rows(table=table, raw=read, count=keyless)
    return clean_table(table=table, raw=read, key=raw.key)
