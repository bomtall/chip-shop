import io
import math
import struct
from typing import TYPE_CHECKING

import xlrd

from fryer.clean.cap_formats import Miscapped, shown_cap, shows_cap
from fryer.clean.error import CleanError
from fryer.clean.unread_cells import NAN, Misread, Shown, Unread
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import XLRD_UNREAD
from fryer.core.xls_records import (
    WORKSHEET_TYPE,
    listed_sheets,
    sheet_records,
    workbook_stream,
)

if TYPE_CHECKING:
    from collections.abc import Collection

# A formula's record, by its number in the BIFF8 specification
FORMULA = 0x0006
# A formula's value that is no number, in the eight bytes a number's would
# take: first a byte saying what it is, 3 for the empty text, and last 0xFFFF
EMPTY_TEXT, NOT_A_NUMBER = 3, b"\xff\xff"
# What xlrd raises beside XLRD_UNREAD once it keeps each cell's style, as
# formatting_info has it: a style number of 0x8000 or more, which overflows the
# signed short it keeps one in, though the file reads without its styles
UNSTYLED = (*XLRD_UNREAD, OverflowError)
UNKEPT = (
    "an error or a formula whose value the file keeps as no text, which fastexcel"
    " reads as empty"
)
# The cell types xlrd reads as a float, a number's or a date's
FLOATS = frozenset({xlrd.XL_CELL_NUMBER, xlrd.XL_CELL_DATE})


def xls_unread(*, data: bytes, sheet: str) -> Misread:
    """Find the cells of an XLS sheet that fastexcel reads otherwise than it means.

    One holding an error, as #N/A, by xlrd's type of each cell, whether the
    cell holds it or a formula's value is one; or a formula whose value is
    kept as the empty text, which a program that does not work formulas out
    writes in place of one, found in the sheet's records, as xlrd does not
    say which cells are formulas, each read as empty. A formula that gives the
    empty text is kept so too, and cannot be told from it, so it is found
    alike. And a number of NaN, by xlrd's value of each cell, which styled as
    a date reads as 1899-12-30, as a crafted file may hold it. Each fails the
    build, named as a sheet shows it, as B7, row by row. And a number under a
    format that shows a cap in its place, as 104 under [<104]0.0;[>=104]"104+",
    by xlrd's number format of its style, which is read as the cap it shows,
    as an XLS file writes a cap elsewhere as text, or fails the build where
    fryer.clean.cap_formats finds it miscapped. Called once the file is
    opened, so xlrd and the walk of its records read it.
    """
    try:
        book = xlrd.open_workbook(
            file_contents=data,
            logfile=io.StringIO(),
            on_demand=True,
            ragged_rows=True,
            formatting_info=True,
        )
        number = book.sheet_names().index(sheet)
        cells = book.sheet_by_index(number)
        kept_empty = _kept_empty(stream=workbook_stream(data=data), number=number)
    except UNSTYLED as error:
        msg = f"the cells of XLS sheet {sheet} do not read: {error!r}"
        raise CleanError(msg) from error
    found = {
        Cell(row=row + 1, column=column + 1): UNKEPT
        if kind == xlrd.XL_CELL_ERROR
        else NAN
        for row in range(cells.nrows)
        for column, (kind, value) in enumerate(
            zip(cells.row_types(row), cells.row_values(row), strict=True)
        )
        if kind == xlrd.XL_CELL_ERROR or (kind in FLOATS and math.isnan(value))
    } | dict.fromkeys(kept_empty, UNKEPT)
    capped = _capped(book=book, cells=cells, passed=found.keys())
    shown = {cell: cap for cell, cap in capped.items() if isinstance(cap, str)}
    found |= {
        cell: cap.holds for cell, cap in capped.items() if isinstance(cap, Miscapped)
    }
    return Misread(
        unread=tuple(
            Unread(reference=cell.reference(), holds=found[cell])
            for cell in sorted(found, key=lambda cell: _order(cell=cell))
        ),
        shown=tuple(
            Shown(cell=cell, text=shown[cell])
            for cell in sorted(shown, key=lambda cell: _order(cell=cell))
        ),
    )


def _capped(
    *, book: xlrd.Book, cells: xlrd.sheet.Sheet, passed: Collection[Cell]
) -> dict[Cell, str | Miscapped]:
    # Each number, but those found unread, under a style whose number format
    # shows a cap in its place, with the cap it shows, or why it is read as
    # neither; none where no format may show a cap, as in nearly every file.
    # xlrd gives some built-in formats no text, as East Asian dates, none of
    # which shows a cap
    codes = {
        key: each.format_str
        for key, each in book.format_map.items()
        if each.format_str is not None and shows_cap(code=each.format_str)
    }
    styles = {
        place: codes[style.format_key]
        for place, style in enumerate(book.xf_list)
        if style.format_key in codes
    }
    if not styles:
        return {}
    capped: dict[Cell, str | Miscapped] = {}
    for row in range(cells.nrows):
        for column, (kind, value) in enumerate(
            zip(cells.row_types(row), cells.row_values(row), strict=True)
        ):
            code = styles.get(cells.cell_xf_index(row, column))
            if code is None or kind != xlrd.XL_CELL_NUMBER:
                continue
            # Made only here, as making a Cell for every cell is slow
            cell = Cell(row=row + 1, column=column + 1)
            shown = shown_cap(code=code, value=value)
            if shown is not None and cell not in passed:
                capped[cell] = shown
    return capped


def _order(*, cell: Cell) -> tuple[int, int]:
    # Row by row, as a sheet's cells are named
    return cell.row, cell.column


def _kept_empty(*, stream: bytes, number: int) -> list[Cell]:
    # The sheet's records start where its BOUNDSHEET says, the worksheets'
    # counted as xlrd counts them
    worksheets = [
        listed
        for listed in listed_sheets(stream=stream)
        if listed.kind == WORKSHEET_TYPE
    ]
    return [
        _place(body=record.body)
        for record in sheet_records(stream=stream, start=worksheets[number].start)
        if record.kind == FORMULA
        and record.body[6] == EMPTY_TEXT
        and record.body[12:14] == NOT_A_NUMBER
    ]


def _place(*, body: bytes) -> Cell:
    # A cell's record starts with its row and column, counted from 0
    row, column = struct.unpack_from("<2H", body)
    return Cell(row=row + 1, column=column + 1)
