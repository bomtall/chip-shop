from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.sheet_cells import sheet_cells
from fryer.clean.unread_cells import unread_cells
from fryer.core.sheet_layout import Cell, column_letters
from fryer.core.workbook import WorkbookError, WorkbookFormat, open_workbook

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.clean.sheet_cells import SheetCells
    from fryer.core.sheet_layout import SheetLayout


def read_sheet_table(*, path: Path, layout: SheetLayout) -> pl.LazyFrame:
    """Read the table on a workbook's sheet as text, a column per header cell.

    The header starts at the cell the layout gives and runs right to the
    first blank cell; each of its cells names a column, its spaces and line
    breaks each made one space. The rows run down from the header to the
    first row blank across the table, or to the sheet's last row, so notes
    or another table may follow below a blank row, or beside a blank column.
    Read by the names in its header, so a sheet renamed, or a table moved or
    headed otherwise, fails the build rather than being read as another. A
    cell that holds an error, as #N/A, fails it too.
    """
    data = path.read_bytes()
    try:
        workbook = open_workbook(data=data)
    except WorkbookError as error:
        raise CleanError(str(error)) from error
    sheets = workbook.reader.sheet_names
    if layout.sheet not in sheets:
        msg = f"the workbook has no sheet {layout.sheet}, only {', '.join(sheets)}"
        raise CleanError(msg)
    cells = sheet_cells(workbook=workbook, sheet=layout.sheet)
    if workbook.format == WorkbookFormat.XLSX:
        _refuse_unread(data=data, sheet=layout.sheet)
    return _table(cells=cells, header=layout.header)


def _refuse_unread(*, data: bytes, sheet: str) -> None:
    unread = unread_cells(data=data, sheet=sheet)
    if unread:
        msg = (
            f"{len(unread)} cells of sheet {sheet}, the first {unread[0]}, hold an"
            " error or a formula whose value the file does not keep, which"
            " fastexcel reads as empty"
        )
        raise CleanError(msg)


def _table(*, cells: SheetCells, header: Cell) -> pl.LazyFrame:
    names = _names(cells=cells, header=header)
    numbers = range(header.column, header.column + len(names))
    columns = [cells.column(number=number) for number in numbers]
    # The first row blank across the table ends it, as does the sheet's end
    end = next(
        (
            row
            for row in range(header.row + 1, cells.height + 1)
            if all(column[row - 1] is None for column in columns)
        ),
        cells.height + 1,
    )
    if end == header.row + 1:
        msg = f"the table headed at {header.reference()} has no rows"
        raise CleanError(msg)
    rows = slice(header.row, end - 1)
    # The column after the header's last cell is blank there, so one holding
    # values in the table's rows has lost its name, as a header cell merged
    # across two columns names only the first
    beside = Cell(row=header.row, column=numbers.stop)
    if any(text is not None for text in cells.column(number=beside.column)[rows]):
        msg = (
            f"column {column_letters(column=beside.column)} holds values in the"
            f" table's rows, below {beside.reference()}, a blank cell of its header:"
            " a column with no name, or a header cell merged across columns"
        )
        raise CleanError(msg)
    return pl.LazyFrame(
        {name: column[rows] for name, column in zip(names, columns, strict=True)},
        schema=dict.fromkeys(names, pl.String),
    )


def _names(*, cells: SheetCells, header: Cell) -> list[str]:
    names: list[str] = []
    column = header.column
    while (text := cells.text(cell=Cell(row=header.row, column=column))) is not None:
        # As one line, so a header written over lines, or with spaces doubled,
        # is declared as it reads
        names.append(" ".join(text.split()))
        column += 1
    if not names:
        msg = f"the table's header starts at {header.reference()}, which is blank"
        raise CleanError(msg)
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        msg = f"the table's header names more than one column {', '.join(repeated)}"
        raise CleanError(msg)
    return names
