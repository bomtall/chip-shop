import io

import xlrd
from xlrd.compdoc import CompDocError

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import Cell

# What xlrd raises for a file it does not read as an XLS workbook: its own
# error, and its compound file reader's, as for a sector chained twice
UNREAD = (xlrd.XLRDError, CompDocError)


def xls_errors(*, data: bytes, sheet: str) -> list[str]:
    """Find the cells of an XLS sheet holding an error, which fastexcel reads as empty.

    By xlrd's type of each cell, an error's whether the cell holds one, as a
    typed #N/A, or a formula's value is one; an XLS file keeps a value for
    every formula, so none is empty for want of one. Each is named as a sheet
    shows it, as B7. Called once fastexcel has read the sheet, so the file is
    a workbook that holds it.
    """
    try:
        # Its messages, as of a file not a whole number of sectors long, go
        # to a log nobody reads, not to standard output; only the sheet asked
        # for is read, and each row only to its last cell
        book = xlrd.open_workbook(
            file_contents=data, logfile=io.StringIO(), on_demand=True, ragged_rows=True
        )
        cells = book.sheet_by_name(sheet)
    except UNREAD as error:
        msg = f"the cells of XLS sheet {sheet} do not read: {error!r}"
        raise CleanError(msg) from error
    return [
        Cell(row=row + 1, column=column + 1).reference()
        for row in range(cells.nrows)
        for column, kind in enumerate(cells.row_types(row))
        if kind == xlrd.XL_CELL_ERROR
    ]
