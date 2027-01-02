from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Literal, assert_type

import fastexcel

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import WorkbookFormat, panicked

if TYPE_CHECKING:
    from collections.abc import Generator

    import polars as pl

    from fryer.core.workbook import Workbook


class Read(StrEnum):
    # The dtypes a sheet is read as, by fastexcel's names for them. It reads
    # one dtype a column, and a sheet's columns mix numbers with text such as
    # [x], so the sheet is read once as each and the reads put together cell
    # by cell. Its text of a number is rounded to nine decimal places, so a
    # number is taken from the read as floats; only a number or a flag reads
    # as a boolean, and only a date or a time as a duration
    STRING = auto()
    FLOAT = auto()
    BOOLEAN = auto()
    DURATION = auto()


# How fastexcel writes a flag, which is as clean_table reads one
FLAGS = frozenset({"true", "false"})
# How fastexcel writes the time of an XLSX or XLS file's date, a number
# formatted as a date, after a space: 12:00:00, to the millisecond where it has
# a fraction
MIDNIGHT = "00:00:00"
# An ODS file keeps the text a formula's error shows, which fastexcel reads:
# Excel's, which LibreOffice shows too, and LibreOffice's own, Err: and a
# number. It reads an XLSX or XLS file's errors as empty, so they are found
# apart
ERRORS = frozenset({"#NULL!", "#DIV/0!", "#VALUE!", "#REF!", "#NAME?", "#NUM!", "#N/A"})
NUMBERED_ERROR = "Err:"


@dataclass(frozen=True, kw_only=True)
class SheetCells:
    # The text of every cell of a sheet, or None where a cell shows nothing:
    # a column at a time, from the first that holds anything, each from row 1
    # to the last row that holds anything
    first_column: int
    height: int
    columns: tuple[tuple[str | None, ...], ...]

    def column(self, *, number: int) -> tuple[str | None, ...]:
        # A column outside those that hold anything is empty
        place = number - self.first_column
        if 0 <= place < len(self.columns):
            return self.columns[place]
        return (None,) * self.height

    def text(self, *, cell: Cell) -> str | None:
        column = self.column(number=cell.column)
        return column[cell.row - 1] if cell.row <= self.height else None


def sheet_cells(*, workbook: Workbook, sheet: str) -> SheetCells:
    """Read every cell of one sheet as text, the same text for the same file.

    A number is written as the shortest text that reads back as the same
    double, in full, with no exponent and a whole number without a point; a
    flag as true or false; a date of an XLSX or XLS file in ISO 8601, as a
    date alone at midnight; and text, an ODS file's dates among it, as written
    less the whitespace at its ends, spaces, tabs, line breaks and
    non-breaking spaces alike. A cell holding only whitespace shows nothing. A
    formula's value is the one the file keeps. An error, a time of day or a
    duration, or a date too far from 1900 to be written fails the build,
    naming its cell and sheet, as does a sheet fastexcel cannot read, as one
    holding a flag of 2, naming its sheet.
    """
    with _failing_build(sheet=sheet):
        sheets = {
            each: _sheet(workbook=workbook, sheet=sheet, dtype=each) for each in Read
        }
        reads = {each: read.to_polars() for each, read in sheets.items()}
    placed = sheets[Read.STRING].selected_columns
    # The rows start at row 1, as each read is asked to, and the columns at the
    # first that holds anything, as fastexcel says
    first = placed[0].absolute_index + 1 if placed else 1
    return SheetCells(
        first_column=first,
        height=reads[Read.STRING].height,
        columns=tuple(
            _column(
                sheet=sheet,
                form=workbook.format,
                column=first + place,
                reads=reads,
                name=each.name,
            )
            for place, each in enumerate(placed)
        ),
    )


@contextmanager
def _failing_build(*, sheet: str) -> Generator[None]:
    # What fastexcel raises on a sheet it cannot read fails the build, not the
    # run: calamine's error, as on a flag of 2 or a number of text, or a panic,
    # neither saying which cell
    try:
        yield
    except fastexcel.FastExcelError as error:
        msg = f"sheet {sheet} does not read: {error}"
        raise CleanError(msg) from error
    except BaseException as error:
        if not panicked(error=error):
            raise
        msg = (
            f"sheet {sheet} does not read, as fastexcel panics on it, as on a date"
            f" too far before 1900 to hold: {error}"
        )
        raise CleanError(msg) from error


def _sheet(*, workbook: Workbook, sheet: str, dtype: Read) -> fastexcel.ExcelSheet:
    # From row 1, so a row's place in a read is its place on the sheet:
    # fastexcel starts at the first row holding anything unless rows are
    # skipped, even none
    return workbook.reader.load_sheet(
        sheet, header_row=None, skip_rows=0, dtypes=dtype.value
    )


def _column(
    *,
    sheet: str,
    form: WorkbookFormat,
    column: int,
    reads: dict[Read, pl.DataFrame],
    name: str,
) -> tuple[str | None, ...]:
    # Of the duration read, only whether a cell is one is kept: a date too far
    # from 1900 is longer than Python's timedelta holds
    cells = zip(
        reads[Read.STRING][name].to_list(),
        reads[Read.FLOAT][name].to_list(),
        reads[Read.BOOLEAN][name].to_list(),
        reads[Read.DURATION][name].is_not_null().to_list(),
        strict=True,
    )
    return tuple(
        _text(
            sheet=sheet,
            form=form,
            column=column,
            row=row,
            text=text,
            number=number,
            flag=flag,
            timed=timed,
        )
        for row, (text, number, flag, timed) in enumerate(cells, start=1)
    )


def _text(  # noqa: PLR0913 - where a cell is and its file's format, for a refusal, and its four reads
    *,
    sheet: str,
    form: WorkbookFormat,
    column: int,
    row: int,
    text: str | None,
    number: float | None,
    flag: bool | None,
    timed: bool,
) -> str | None:
    if number is not None and flag is not None and text not in FLAGS:
        return number_text(value=number)
    if timed:
        if text is None:
            raise _unread(
                sheet=sheet, column=column, row=row, holds=_untexted(form=form)
            )
        return _date_text(text=text)
    if text is None:
        return None
    # The whitespace a source leaves at either end of a text, as after Wave 84,
    # is no part of it, so a key or a value reads as it would without it, and
    # a cell of whitespace alone shows nothing
    trimmed = text.strip()
    if not trimmed:
        return None
    if _is_error(text=trimmed):
        raise _unread(sheet=sheet, column=column, row=row, holds=f"the error {trimmed}")
    return trimmed


def _untexted(*, form: WorkbookFormat) -> str:
    # What a cell holds that fastexcel reads as a duration and gives no text
    match form:
        case WorkbookFormat.XLSX | WorkbookFormat.XLS:
            # A date outside the years chrono holds, some 262,000 either side
            # of the year 0, a number styled as a date in either, which
            # calamine reads alike
            return "a date too far from 1900 to be written"
        case _:
            # A time of day or a duration. The type checker holds that no
            # other format is left, so a format added must say here what such
            # a cell of it holds
            assert_type(form, Literal[WorkbookFormat.ODS])
            return "a time of day or a duration, which is not read"


def _unread(*, sheet: str, column: int, row: int, holds: str) -> CleanError:
    # A cell that fails the build, named as its sheet shows it. Its Cell is
    # made here alone, as making one for every cell read slows a sheet by half
    msg = f"{Cell(row=row, column=column).reference()} of sheet {sheet} holds {holds}"
    return CleanError(msg)


def _is_error(*, text: str) -> bool:
    numbered = text.removeprefix(NUMBERED_ERROR)
    return text in ERRORS or (numbered != text and numbered.isdigit())


def number_text(*, value: float) -> str:
    # Python's repr is the shortest text that reads back as the double, but
    # writes 1e-07 and 10.0: written out in full, and a whole number without
    # its point, as clean_table reads an integer
    return format(Decimal(repr(value)), "f").removesuffix(".0")


def _date_text(*, text: str) -> str:
    day, _, time = text.partition(" ")
    return day if time == MIDNIGHT else f"{day}T{time}"
