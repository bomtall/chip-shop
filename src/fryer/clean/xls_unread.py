import io
import struct
from typing import TYPE_CHECKING

import xlrd
from xlrd.compdoc import CompDoc

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import XLRD_UNREAD

if TYPE_CHECKING:
    from collections.abc import Iterator

# The records read, by their numbers in the BIFF8 specification, and the
# header before each, its number and its size
EOF, BOUNDSHEET, FORMULA = 0x000A, 0x0085, 0x0006
HEADER = struct.Struct("<2H")
# A BOUNDSHEET's type of sheet for a worksheet, the only kind xlrd counts
WORKSHEET_TYPE = 0x00
# A formula's value that is no number, in the eight bytes a number's would
# take: first a byte saying what it is, 3 for the empty text, and last 0xFFFF
EMPTY_TEXT, NOT_A_NUMBER = 3, b"\xff\xff"


def xls_unread(*, data: bytes, sheet: str) -> list[str]:
    """Find the cells of an XLS sheet that fastexcel reads as empty and are not.

    One holding an error, as #N/A, by xlrd's type of each cell, whether the
    cell holds it or a formula's value is one; or a formula whose value is
    kept as the empty text, which a program that does not work formulas out
    writes in place of one, found in the sheet's records, as xlrd does not
    say which cells are formulas. A formula that gives the empty text is kept
    so too, and cannot be told from it, so it is found alike. Each is named as
    a sheet shows it, as B7, row by row. Called once the file is opened, so
    xlrd reads it.
    """
    try:
        book = xlrd.open_workbook(
            file_contents=data, logfile=io.StringIO(), on_demand=True, ragged_rows=True
        )
        number = book.sheet_names().index(sheet)
        cells = book.sheet_by_index(number)
        # Named Workbook by Excel 97 on, and Book before, as xlrd finds it
        document = CompDoc(data, logfile=io.StringIO())
        stream = document.get_named_stream("Workbook") or document.get_named_stream(
            "Book"
        )
        kept_empty = _kept_empty(stream=stream, number=number)
    except XLRD_UNREAD as error:
        msg = f"the cells of XLS sheet {sheet} do not read: {error!r}"
        raise CleanError(msg) from error
    errors = [
        Cell(row=row + 1, column=column + 1)
        for row in range(cells.nrows)
        for column, kind in enumerate(cells.row_types(row))
        if kind == xlrd.XL_CELL_ERROR
    ]
    found = sorted([*errors, *kept_empty], key=lambda cell: (cell.row, cell.column))
    return [cell.reference() for cell in found]


def _kept_empty(*, stream: bytes, number: int) -> list[Cell]:
    # The sheet's records start where its BOUNDSHEET says, the worksheets'
    # counted as xlrd counts them
    starts = [
        struct.unpack_from("<I", body)[0]
        for kind, body in _records(stream=stream, start=0)
        if kind == BOUNDSHEET and body[5] == WORKSHEET_TYPE
    ]
    return [
        _place(body=body)
        for kind, body in _records(stream=stream, start=starts[number])
        if kind == FORMULA and body[6] == EMPTY_TEXT and body[12:14] == NOT_A_NUMBER
    ]


def _records(*, stream: bytes, start: int) -> Iterator[tuple[int, bytes]]:
    # Each record's number and what follows its header, from start to the
    # first EOF, which ends the workbook's own records, and a sheet's cells,
    # as they come before any chart drawn on it, whose records are a BOF to an
    # EOF of their own; a stream that ends first raises struct.error
    at, kind = start, None
    while kind != EOF:
        kind, size = HEADER.unpack_from(stream, at)
        yield kind, stream[at + HEADER.size : at + HEADER.size + size]
        at += HEADER.size + size


def _place(*, body: bytes) -> Cell:
    # A cell's record starts with its row and column, counted from 0
    row, column = struct.unpack_from("<2H", body)
    return Cell(row=row + 1, column=column + 1)
