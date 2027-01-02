from typing import TYPE_CHECKING

from fryer.clean.sheet_table import read_table_past_blanks
from fryer.core.header_blanks import HeaderBlanks

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

    from fryer.core.sheet_layout import SheetLayout

# A header whose every column its own cell heads, as a source that names no
# blank header cell reads it
NO_BLANKS = HeaderBlanks(unheaded=(), blank_columns=())


def read_sheet_table(*, path: Path, layout: SheetLayout) -> pl.LazyFrame:
    # A workbook's table as the build reads one whose source names no blank
    # header cell, as the tests read a fixture's or a synthetic sheet's
    return read_table_past_blanks(path=path, layout=layout, blanks=NO_BLANKS)
