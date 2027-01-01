import io
import zipfile
from dataclasses import dataclass
from enum import StrEnum, auto

import fastexcel

from fryer.core.zip_members import UNREADABLE

# What a zip holds that says which workbook it is, as calamine, which
# fastexcel reads with, tells them apart: an XLSX file's list of its sheets,
# and the member saying an ODS file is one, beside its cells
XLSX_WORKBOOK = "xl/workbook.xml"
ODS_MEMBERS = frozenset({"mimetype", "content.xml"})
# The first bytes of a compound file, which an XLS file is, its sheets in a
# stream within it; calamine reads one as XLS or not at all
COMPOUND_FILE = bytes.fromhex("d0cf11e0a1b11ae1")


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
    refused.
    """
    form = _format(data=data)
    try:
        reader = fastexcel.read_excel(data)
    except fastexcel.FastExcelError as error:
        msg = f"not a readable {form.upper()} workbook: {error}"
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
