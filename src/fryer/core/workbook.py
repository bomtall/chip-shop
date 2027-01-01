import io
import struct
import zipfile
from dataclasses import dataclass
from enum import StrEnum, auto

import fastexcel
import xlrd
from xlrd.compdoc import CompDocError

from fryer.core.zip_members import UNREADABLE

# What a zip holds that says which workbook it is, as calamine, which
# fastexcel reads with, tells them apart: an XLSX file's list of its sheets,
# and the member saying an ODS file is one, beside its cells
XLSX_WORKBOOK = "xl/workbook.xml"
ODS_MEMBERS = frozenset({"mimetype", "content.xml"})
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
# What pyo3 raises when calamine's Rust panics, as on an XLS file cut off
# after its header: a BaseException, not an Exception, of a class no module
# exports, so it is known by its name
PANIC = "PanicException"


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
        if type(error).__name__ != PANIC:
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
    # refuses, as zipfile reads a zip before calamine does; a file xlrd reads
    # may still fail in calamine, or make it ask for more memory than there
    # is, which ends the process, and no check here stands before that
    try:
        xlrd.open_workbook(file_contents=data, logfile=io.StringIO(), ragged_rows=True)
    except XLRD_UNREAD as error:
        msg = f"not a readable XLS workbook, as xlrd reads it: {error!r}"
        raise WorkbookError(msg) from error
