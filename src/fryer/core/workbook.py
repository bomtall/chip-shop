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
# What pyo3, which fastexcel is built with, raises when its Rust panics, as
# chrono does on an XLSX date too far before 1900 to hold: a BaseException,
# not an Exception, of a class each module built with pyo3 makes its own and
# none exports, so it is known by its module and name
PANIC = "pyo3_runtime.PanicException"


class WorkbookFormat(StrEnum):
    XLSX = auto()
    ODS = auto()


class WorkbookError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class Workbook:
    # A workbook as fastexcel reads it, with its format, which says where to
    # look for what fastexcel does not tell
    format: WorkbookFormat
    reader: fastexcel.ExcelReader


def open_workbook(*, data: bytes) -> Workbook:
    """Open an XLSX or ODS workbook, and no other kind.

    fastexcel reads a cell holding an error, such as #N/A, as an empty one,
    which an XLSX file's XML says it is not, and an ODS file keeps the error's
    text. An XLS or XLSB file, which fastexcel reads too, is binary, so its
    errors could not be told from empty cells, and it is refused.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            names = frozenset(archive.namelist())
    except UNREADABLE as error:
        msg = f"not an XLSX or ODS workbook, as not a zip: {error}"
        raise WorkbookError(msg) from error
    if XLSX_WORKBOOK in names:
        form = WorkbookFormat.XLSX
    elif names >= ODS_MEMBERS:
        form = WorkbookFormat.ODS
    else:
        msg = (
            f"not an XLSX or ODS workbook: a zip with neither {XLSX_WORKBOOK} nor"
            f" {' and '.join(sorted(ODS_MEMBERS))}"
        )
        raise WorkbookError(msg)
    try:
        reader = fastexcel.read_excel(data)
    except fastexcel.FastExcelError as error:
        msg = f"not a readable {form.upper()} workbook: {error}"
        raise WorkbookError(msg) from error
    return Workbook(format=form, reader=reader)


def panicked(*, error: BaseException) -> bool:
    # Whether fastexcel's Rust panicked, the fault of the file it read, so a
    # build fails on it; what else is no Exception, as an interrupt, is not,
    # and is left to end the run. Every catch of a panic asks here
    kind = type(error)
    return f"{kind.__module__}.{kind.__qualname__}" == PANIC
