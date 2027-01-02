from typing import TYPE_CHECKING, Literal, assert_type

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.ods_unread import ods_unread
from fryer.clean.sheet_cells import sheet_cells
from fryer.clean.sheet_periods import NOTE_OPENS
from fryer.clean.unread_cells import Misread, unread_cells
from fryer.clean.xls_unread import xls_unread
from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import (
    TITLE_CELL,
    Cell,
    column_letters,
    one_line,
    reads_as,
)
from fryer.core.workbook import WorkbookError, WorkbookFormat, open_workbook

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.clean.sheet_cells import SheetCells
    from fryer.clean.unread_cells import Shown
    from fryer.core.header_blanks import HeaderBlanks
    from fryer.core.sheet_layout import SheetLayout
    from fryer.core.workbook import Workbook


class HeaderColumn(FrozenModel):
    # A column the table's header names, by the name it is read by and its
    # number, the first column being 1
    name: str
    column: int


class Header(FrozenModel):
    # The table's header as read: each column it names, in order, the columns
    # blank throughout it runs over, and the number of the column right after
    # its last cell
    named: tuple[HeaderColumn, ...]
    blank: tuple[int, ...]
    stop: int


def read_table_past_blanks(
    *, path: Path, layout: SheetLayout, blanks: HeaderBlanks
) -> pl.LazyFrame:
    """Read the table on a workbook's sheet as text, a column per header cell.

    The header starts at the cell the layout gives and runs right to the
    first blank cell; each of its cells names a column, its spaces and line
    breaks each made one space. It runs on past a cell the source says is
    blank over a column the table reads, which it names by the name the
    source gives, or over a column blank throughout, which it passes over;
    each such cell that holds text, each such column that holds a value below
    its header cell, in the table's rows or above them, and a header that
    ends before any of them, fail the build, so a release that heads or fills
    one is not read otherwise than the source says. Where the layout gives a
    row of units, each column is named by its header cell and the cell below
    it, on a line of its own, as Entry rate and (%) name Entry rate (%),
    before any notes the header cell gives in square brackets, as 2025 [p]
    and (number) name 2025 (number) [p], as a period's header cell that gives
    both writes them, or by its header cell alone where the cell below is
    blank, so a release that gives a column in another unit names it
    otherwise. The rows run down from the layout's first row to the first row
    blank across the table, or to the sheet's last row, so notes or another
    table may follow below a blank row, or beside a blank column. The first
    row is right below the header, and its units, unless the table's totals
    and a blank row part its rows from it; then each row passed over but the
    last must hold something, as a total does, and the last be blank, so a
    release that adds or drops a row above the rows fails rather than read a
    total as a row or pass a row over. Read by the names in its header, so a
    sheet renamed, or a table moved or headed otherwise, fails the build
    rather than being read as another. A cell that holds an error, as #N/A,
    fails it too, as does one that fastexcel reads otherwise than its file
    means, as an ODS boolean written 1, even outside the table.

    Where the layout gives a title, the sheet's must read so: start with the
    text before its first gap, then hold the text after each gap in order,
    so a sheet named by its number that a release gives another table of the
    same header fails too, though the years its title names move on. Where
    it gives a footer, the rows end at the first row that holds one cell
    alone, in any of the table's columns, starting with it, as a source line
    right below them, with no blank row between, does.
    """
    cells = read_sheet(path=path, sheet=layout.sheet)
    if layout.title is not None:
        _refuse_retitled(cells=cells, sheet=layout.sheet, title=layout.title)
    return _table(cells=cells, layout=layout, blanks=blanks)


def read_sheet(*, path: Path, sheet: str) -> SheetCells:
    """Read every cell of a workbook's sheet as text, as sheet_cells reads it.

    A file that is no workbook fastexcel and xlrd can read, a workbook
    without the sheet, and a cell that holds an error, or a formula whose
    value the file does not keep, which fastexcel reads as empty, fail the
    build, so nothing is read from a sheet as other than it holds. A number
    an XLSX or XLS file's format shows as a cap in its place, as 104 under
    [<104]0.0;[>=104]"104+", reads as the cap it shows, 104+, as an XLS file
    writes one as text, so both read alike.
    """
    data = path.read_bytes()
    workbook = workbook_of(data=data)
    sheets = workbook.reader.sheet_names
    if sheet not in sheets:
        msg = f"the workbook has no sheet {sheet}, only {', '.join(sheets)}"
        raise CleanError(msg)
    cells = sheet_cells(workbook=workbook, sheet=sheet)
    shown = _refuse_unread(form=workbook.format, data=data, sheet=sheet)
    return cells.with_texts(texts={each.cell: each.text for each in shown})


def workbook_of(*, data: bytes) -> Workbook:
    # As open_workbook opens it, a file that is no workbook it reads failing
    # the build
    try:
        return open_workbook(data=data)
    except WorkbookError as error:
        raise CleanError(str(error)) from error


def _refuse_retitled(*, cells: SheetCells, sheet: str, title: str) -> None:
    text = cells.text(cell=TITLE_CELL)
    if text is None or not reads_as(text=text, pattern=title):
        msg = (
            f"sheet {sheet} is titled {text or 'nothing'}, in"
            f" {TITLE_CELL.reference()}, where its title reads {title}: another"
            " table, as a release that numbers its sheets otherwise puts there"
        )
        raise CleanError(msg)


def _refuse_unread(
    *, form: WorkbookFormat, data: bytes, sheet: str
) -> tuple[Shown, ...]:
    # What fastexcel reads otherwise than the file means, found apart: in an
    # XLSX sheet's XML, as an error, which it reads as empty; in an XLS
    # sheet's cells and records, alike; and in an ODS sheet's XML, as a time,
    # which it reads as empty unless written in full, though an ODS file keeps
    # an error's text, which sheet_cells refuses. Each fails the build, but a
    # number an XLSX or XLS file's format shows as a cap, which is given back
    # to be read as the cap
    match form:
        case WorkbookFormat.XLSX:
            misread = unread_cells(data=data, sheet=sheet)
        case WorkbookFormat.XLS:
            misread = xls_unread(data=data, sheet=sheet)
        case _:
            # The type checker holds that no other format is left, so a format
            # added must say here how what fastexcel misreads in it is found
            assert_type(form, Literal[WorkbookFormat.ODS])
            misread = Misread(
                unread=tuple(ods_unread(data=data, sheet=sheet)), shown=()
            )
    unread = misread.unread
    if unread:
        first = unread[0]
        msg = (
            f"{len(unread)} cells of sheet {sheet} are not read as the file means"
            f" them: the first, {first.reference}, holds {first.holds}"
        )
        raise CleanError(msg)
    return misread.shown


def _table(
    *, cells: SheetCells, layout: SheetLayout, blanks: HeaderBlanks
) -> pl.LazyFrame:
    header, first = layout.header, layout.first_row
    read = _header(cells=cells, layout=layout, blanks=blanks)
    names = [each.name for each in read.named]
    columns = [cells.column(number=each.column) for each in read.named]
    _refuse_moved(columns=columns, layout=layout)
    # The first row blank across the table ends it, as does the sheet's end,
    # or a footer
    end = next(
        (
            row
            for row in range(first, cells.height + 1)
            if _blank(columns=columns, row=row)
            or _footed(columns=columns, row=row, footer=layout.footer)
        ),
        cells.height + 1,
    )
    if end <= first:
        msg = f"the table headed at {header.reference()} has no rows"
        raise CleanError(msg)
    rows = slice(first - 1, end - 1)
    # The column after the header's last cell is blank there, so one holding
    # values in the table's rows has lost its name, as a header cell merged
    # across two columns names only the first
    beside = Cell(row=header.row, column=read.stop)
    if any(text is not None for text in cells.column(number=beside.column)[rows]):
        msg = (
            f"column {column_letters(column=beside.column)} holds values in the"
            f" table's rows, below {beside.reference()}, a blank cell of its header:"
            " a column with no name, or a header cell merged across columns"
        )
        raise CleanError(msg)
    _refuse_filled(cells=cells, layout=layout, blank=read.blank, end=end)
    return pl.LazyFrame(
        {name: column[rows] for name, column in zip(names, columns, strict=True)},
        schema=dict.fromkeys(names, pl.String),
    )


def _refuse_moved(
    *, columns: Sequence[tuple[str | None, ...]], layout: SheetLayout
) -> None:
    # Where a source passes rows over, those between the header, and its
    # units, and the first row are the table's totals, then the blank row that
    # parts them from its rows
    header, first_row = layout.header, layout.first_row
    passed = range(layout.header_end() + 1, first_row)
    if not passed:
        return
    *totals, parting = passed
    if not _blank(columns=columns, row=parting):
        msg = (
            f"row {parting} holds values, where a blank row parts the totals of"
            f" the table headed at {header.reference()} from its rows, from row"
            f" {first_row}: a row added or dropped above them, or the blank row"
            " gone"
        )
        raise CleanError(msg)
    dropped = [row for row in totals if _blank(columns=columns, row=row)]
    if dropped:
        msg = (
            f"row {dropped[0]} is blank, where a row of the totals of the table"
            f" headed at {header.reference()} is, above its rows from row"
            f" {first_row}: a row dropped above them"
        )
        raise CleanError(msg)


def _footed(
    *, columns: Sequence[tuple[str | None, ...]], row: int, footer: str | None
) -> bool:
    # Whether the row holds one cell alone, in whichever of the table's
    # columns, and it starts with the footer, as a source line does, in the
    # first column or, as the ONS's workforce jobs write it, in the last, so a
    # row of values one of whose cells starts so is read as a row
    held = [
        text for column in columns if (text := _at(column=column, row=row)) is not None
    ]
    return footer is not None and len(held) == 1 and held[0].startswith(footer)


def _at(*, column: tuple[str | None, ...], row: int) -> str | None:
    # A row past the column's last cell holds nothing
    return column[row - 1] if row <= len(column) else None


def _blank(*, columns: Sequence[tuple[str | None, ...]], row: int) -> bool:
    # Across the table's columns
    return all(_at(column=column, row=row) is None for column in columns)


def _with_unit(
    *, cells: SheetCells, layout: SheetLayout, header: str, column: int
) -> str:
    # A header cell's text, and where the header takes a row of units too, as
    # its last, the unit below it, on a line of its own, before any notes the
    # cell gives in square brackets, as 2025 [p] over (number) reads 2025
    # (number) [p], so a period's notes still come last, as a cell that gives
    # both writes them
    if not layout.units_row:
        return header
    unit = cells.text(cell=Cell(row=layout.header_end(), column=column))
    if unit is None:
        return header
    before, opens, notes = header.partition(NOTE_OPENS)
    return f"{before}\n{unit} {opens}{notes}"


def _header(*, cells: SheetCells, layout: SheetLayout, blanks: HeaderBlanks) -> Header:
    # Each header cell from the first rightwards, to the first blank one but
    # those of the columns the source reads by the names it gives, and of the
    # columns blank throughout, each of which must be blank
    start = layout.header
    unheaded = {each.column: each.name for each in blanks.unheaded}
    named: list[HeaderColumn] = []
    blank: list[int] = []
    column = start.column
    while True:
        cell = Cell(row=start.row, column=column)
        text = cells.text(cell=cell)
        if column in unheaded or column in blanks.blank_columns:
            _refuse_headed(cell=cell, text=text)
            if column in unheaded:
                named.append(HeaderColumn(name=unheaded[column], column=column))
            else:
                blank.append(column)
        elif text is None:
            break
        else:
            name = _with_unit(cells=cells, layout=layout, header=text, column=column)
            named.append(HeaderColumn(name=one_line(text=name), column=column))
        column += 1
    _refuse_unreached(blanks=blanks, stop=column)
    names = [each.name for each in named]
    if not names:
        msg = f"the table's header starts at {start.reference()}, which is blank"
        raise CleanError(msg)
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        msg = f"the table's header names more than one column {', '.join(repeated)}"
        raise CleanError(msg)
    return Header(named=tuple(named), blank=tuple(blank), stop=column)


def _refuse_headed(*, cell: Cell, text: str | None) -> None:
    # A cell the source says is blank that a release heads, whose column would
    # otherwise be read by a name the sheet does not give, or passed over
    if text is not None:
        msg = (
            f"{cell.reference()} is headed {text}, where the source says the"
            " table's header cell there is blank: a column a release heads"
        )
        raise CleanError(msg)


def _refuse_unreached(*, blanks: HeaderBlanks, stop: int) -> None:
    # Each column whose header cell the source says is blank is one the header
    # runs over, so a header that ends before it, as one a release cuts short,
    # fails rather than leave it unread
    unreached = sorted(column for column in blanks.columns() if column >= stop)
    if unreached:
        msg = (
            f"the table's header ends before column"
            f" {column_letters(column=unreached[0])}, whose header cell the source"
            " says is blank: a header a release cuts short"
        )
        raise CleanError(msg)


def _refuse_filled(
    *, cells: SheetCells, layout: SheetLayout, blank: Sequence[int], end: int
) -> None:
    # Each column the source says is blank throughout is blank below its
    # header cell to the table's last row, so a release that fills one fails
    # rather than having it passed over unseen
    for number in blank:
        column = cells.column(number=number)
        filled = next(
            (
                row
                for row in range(layout.header.row + 1, end)
                if _at(column=column, row=row) is not None
            ),
            None,
        )
        if filled is not None:
            cell = Cell(row=filled, column=number)
            msg = (
                f"{cell.reference()} holds {_at(column=column, row=filled)}, where"
                f" the source says column {column_letters(column=number)} is blank"
                " throughout: a column a release fills"
            )
            raise CleanError(msg)
