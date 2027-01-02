import io
import struct
import zipfile
from dataclasses import dataclass
from enum import StrEnum, auto

import fastexcel
import xlrd
from xlrd.compdoc import CompDocError

from fryer.core.xls_records import Bounds, sheet_bounds, workbook_stream
from fryer.core.zip_members import UNREADABLE

# What a zip holds that says which workbook it is, as calamine, which
# fastexcel reads with, tells them apart: an XLSX file's list of its sheets,
# and the member saying an ODS file is one, beside its cells
XLSX_WORKBOOK = "xl/workbook.xml"
ODS_CONTENT = "content.xml"
ODS_MEMBERS = frozenset({"mimetype", ODS_CONTENT})
# The first bytes of a compound file, which an XLS file is, its sheets in a
# stream within it; calamine reads one as XLS or not at all
COMPOUND_FILE = bytes.fromhex("d0cf11e0a1b11ae1")
# What xlrd raises for an XLS file it cannot read, each seen on a broken one:
# its own error, and its compound file reader's, as for a sector chained
# twice; a lookup past what it holds, as of a string past the table of
# strings, a style it has not read or a code page it does not know; text
# that does not decode; an assertion, as of a cell past the 256th column,
# which Excel 97 to 2003 cannot write though other programs do; and a record
# cut short
XLRD_UNREAD = (
    xlrd.XLRDError,
    CompDocError,
    LookupError,
    ValueError,
    AssertionError,
    struct.error,
)
# The most rows and columns a BIFF8 sheet has, as Excel 97 to 2003 write them
BIFF8_ROWS, BIFF8_COLUMNS = 65_536, 256
# What pyo3, which fastexcel is built with, raises when its Rust panics, as
# chrono does on an XLSX date too far before 1900 to hold, or calamine on an
# XLS file whose records xlrd passes over: a BaseException, not an Exception,
# of a class each module built with pyo3 makes its own and none exports, so it
# is known by its module and name
PANIC = "pyo3_runtime.PanicException"


class WorkbookFormat(StrEnum):
    XLSX = auto()
    ODS = auto()
    XLS = auto()


class WorkbookError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class Workbook:
    # A workbook as fastexcel reads it, with its format, which says where to
    # look for what fastexcel does not tell
    format: WorkbookFormat
    reader: fastexcel.ExcelReader


def open_workbook(*, data: bytes) -> Workbook:
    """Open an XLSX, ODS or XLS workbook, and no other kind.

    fastexcel reads a cell holding an error, such as #N/A, as an empty one,
    which an XLSX file's XML says it is not, an ODS file keeps the error's
    text, and xlrd reads an XLS file's cells by their type. An XLSB file,
    which fastexcel reads too, keeps its cells as binary nothing else here
    reads, so its errors could not be told from empty cells, and it is
    refused. A file that does not read fails as no workbook, whichever reader
    it fails in.
    """
    form = _format(data=data)
    if form == WorkbookFormat.XLS:
        _refuse_unread_xls(data=data)
    try:
        reader = fastexcel.read_excel(data)
    except fastexcel.FastExcelError as error:
        msg = f"not a readable {form.upper()} workbook: {error}"
        raise WorkbookError(msg) from error
    except BaseException as error:
        if not panicked(error=error):
            raise
        msg = f"not a readable {form.upper()} workbook, as fastexcel panics: {error}"
        raise WorkbookError(msg) from error
    return Workbook(format=form, reader=reader)


def _format(*, data: bytes) -> WorkbookFormat:
    if data.startswith(COMPOUND_FILE):
        return WorkbookFormat.XLS
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            names = frozenset(archive.namelist())
    except UNREADABLE as error:
        msg = (
            "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound"
            f" file: {error}"
        )
        raise WorkbookError(msg) from error
    if XLSX_WORKBOOK in names:
        return WorkbookFormat.XLSX
    if names >= ODS_MEMBERS:
        return WorkbookFormat.ODS
    msg = (
        f"not an XLSX, ODS or XLS workbook: a zip with neither {XLSX_WORKBOOK} nor"
        f" {' and '.join(sorted(ODS_MEMBERS))}"
    )
    raise WorkbookError(msg)


def _refuse_unread_xls(*, data: bytes) -> None:
    # Every sheet read by xlrd before fastexcel opens the file, as calamine
    # reads every sheet as it opens one and panics on some files xlrd
    # refuses, or reads a directory chained to itself until memory runs out,
    # as zipfile reads a zip before calamine does
    try:
        xlrd.open_workbook(file_contents=data, logfile=io.StringIO(), ragged_rows=True)
    except XLRD_UNREAD as error:
        msg = f"not a readable XLS workbook, as xlrd reads it: {error!r}"
        raise WorkbookError(msg) from error
    # calamine asks memory for a sheet's cells as its DIMENSIONS record bounds
    # them, which xlrd does not read, so bounds that run backwards ask it for
    # hundreds of gigabytes and end the process, past any except; each
    # sheet's, of every type calamine reads, is judged first
    try:
        bounds = sheet_bounds(stream=workbook_stream(data=data))
    except XLRD_UNREAD as error:
        msg = f"not a readable XLS workbook, as its records do not read: {error!r}"
        raise WorkbookError(msg) from error
    unsound = [each for each in bounds if not _sound(bounds=each)]
    if unsound:
        # Named by its place in the file's list of sheets, as a sheet of any
        # type is judged, before any is read by its name
        first = unsound[0]
        msg = (
            f"not a readable XLS workbook: the sheet it lists at place {first.sheet}"
            f" bounds its cells from row {first.first_row + 1} to {first.rows_end}"
            f" and from column {first.first_column + 1} to {first.columns_end},"
            f" where neither may run backwards nor past BIFF8's {BIFF8_ROWS:,} rows"
            f" and {BIFF8_COLUMNS} columns, as calamine would ask memory for them"
            " all"
        )
        raise WorkbookError(msg)


def _sound(*, bounds: Bounds) -> bool:
    # A first row or column equal to one past the last bounds none, as an
    # empty sheet's record of noughts does
    return (
        bounds.first_row <= bounds.rows_end <= BIFF8_ROWS
        and bounds.first_column <= bounds.columns_end <= BIFF8_COLUMNS
    )


def panicked(*, error: BaseException) -> bool:
    # Whether fastexcel's Rust panicked, the fault of the file it read, so a
    # build fails on it; what else is no Exception, as an interrupt, is not,
    # and is left to end the run. Every catch of a panic asks here
    kind = type(error)
    return f"{kind.__module__}.{kind.__qualname__}" == PANIC
