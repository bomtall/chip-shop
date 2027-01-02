import math
from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Literal, assert_type

import fastexcel

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import WorkbookFormat, panicked

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping

    import polars as pl

    from fryer.core.workbook import Workbook


class Read(StrEnum):
    # The dtypes a sheet is read as, by fastexcel's names for them. It reads
    # one dtype a column, and a sheet's columns mix numbers with text such as
    # [x], so the sheet is read once as each and the reads put together cell
    # by cell. Its text of a number is rounded to nine decimal places, so a
    # number is taken from the read as floats; only a number or a flag reads
    # as a boolean, and only a date or a time as a duration, the number of
    # days it is kept as, to the millisecond
    STRING = auto()
    FLOAT = auto()
    BOOLEAN = auto()
    DURATION = auto()


# How fastexcel writes a flag, which is as clean_table reads one
FLAGS = frozenset({"true", "false"})
# How fastexcel writes the time of an XLSX or XLS file's date, a number
# formatted as a date, after a space: 12:00:00, to the millisecond where it has
# a fraction, as 12:00:00.500
MIDNIGHT = "00:00:00"
# A day in milliseconds, as fastexcel reads a duration. An XLSX or XLS date or
# time under a day is a time of day alone in a file counting from 1900, whose
# day 0 is no date, and which fastexcel writes as on 1899-12-31, as openpyxl
# and xlrd read one. In a file counting from 1904, day 0 is 1904-01-01, a date
# Excel shows, so such a cell is a time of day or a date that day, told apart
# only by its style, which is not read, and it fails the build
DAY = 86_400_000
DAY_ZERO, DAY_ZERO_OF_1904 = "1899-12-31", "1904-01-01"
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

    def with_texts(self, *, texts: Mapping[Cell, str]) -> SheetCells:
        # The sheet with these cells read as these texts, as a number whose
        # format shows a cap in its place reads as the cap. Each is a cell
        # read, as fastexcel read a number there, so inside the columns held
        columns = list(self.columns)
        for cell, text in texts.items():
            place = cell.column - self.first_column
            column = list(columns[place])
            column[cell.row - 1] = text
            columns[place] = tuple(column)
        return replace(self, columns=tuple(columns))


def sheet_cells(*, workbook: Workbook, sheet: str) -> SheetCells:
    """Read every cell of one sheet as text, the same text for the same file.

    A number is written as the shortest text that reads back as the same
    double, in full, with no exponent and a whole number without a point; a
    flag as true or false; a date of an XLSX or XLS file in ISO 8601, as a
    date alone at midnight, and a time of day alone, a number styled as a date
    or time under a day in a file that counts from 1900, as its time,
    12:30:05; and text, an ODS file's dates among it, as written less the
    whitespace at its ends, spaces, tabs, line breaks and non-breaking spaces
    alike. A cell holding only whitespace shows nothing. A formula's value is
    the one the file keeps. An error, a number that is not finite, as NaN, a
    date too far from 1900 to be written, or a number under a day in a file
    that counts from 1904 fails the build, naming its cell and sheet, as does
    a sheet fastexcel cannot read, as one holding a flag of 2, naming its
    sheet. An ODS time of day or duration, which fastexcel gives no text, reads
    as empty, as an XLSX or XLS error does, for the reader of the table to
    refuse.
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
    # The duration read is kept in milliseconds, as a date too far from 1900
    # is longer than Python's timedelta holds
    cells = zip(
        reads[Read.STRING][name].to_list(),
        reads[Read.FLOAT][name].to_list(),
        reads[Read.BOOLEAN][name].to_list(),
        reads[Read.DURATION][name].dt.total_milliseconds().to_list(),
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
            milliseconds=milliseconds,
        )
        for row, (text, number, flag, milliseconds) in enumerate(cells, start=1)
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
    milliseconds: int | None,
) -> str | None:
    if number is not None and flag is not None and text not in FLAGS:
        written = number_text(value=number)
        if not math.isfinite(number):
            # As a crafted file may hold it, as nan or inf, which no
            # spreadsheet program keeps as a number
            holds = f"the value {written}, which is no finite number"
            raise _unread(sheet=sheet, column=column, row=row, holds=holds)
        return written
    if milliseconds is not None:
        if text is None:
            _refuse_untexted(sheet=sheet, form=form, column=column, row=row)
            return None
        return _timed_text(
            sheet=sheet, column=column, row=row, text=text, milliseconds=milliseconds
        )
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


def _refuse_untexted(
    *, sheet: str, form: WorkbookFormat, column: int, row: int
) -> None:
    # A cell that fastexcel reads as a duration and gives no text
    match form:
        case WorkbookFormat.XLSX | WorkbookFormat.XLS:
            # A date outside the years chrono holds, some 262,000 either side
            # of the year 0, a number styled as a date in either, which
            # calamine reads alike
            holds = "a date too far from 1900 to be written"
            raise _unread(sheet=sheet, column=column, row=row, holds=holds)
        case _:
            # A time of day or a duration, which fastexcel reads so only where
            # written in full, as PT08H34M00S, and which reads as empty here,
            # as fryer.clean.ods_unread refuses every one, however written. The
            # type checker holds that no other format is left, so a format
            # added must say here what such a cell of it holds
            assert_type(form, Literal[WorkbookFormat.ODS])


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


def _timed_text(
    *, sheet: str, column: int, row: int, text: str, milliseconds: int
) -> str:
    # A time of day alone as its time, and a date as its day and time. A date
    # of NaN, which fastexcel writes as on 1899-12-30, reads so, for
    # fryer.clean.unread_cells or fryer.clean.xls_unread to find
    day = text.partition(" ")[0]
    if 0 <= milliseconds < DAY and day == DAY_ZERO:
        return _time_text(milliseconds=milliseconds)
    if 0 <= milliseconds < DAY and day == DAY_ZERO_OF_1904:
        holds = (
            f"a time of day or a date on {DAY_ZERO_OF_1904}, day 0 of a file that"
            " counts from 1904, which are told apart only by its style"
        )
        raise _unread(sheet=sheet, column=column, row=row, holds=holds)
    return _date_text(text=text)


def _date_text(*, text: str) -> str:
    day, _, time = text.partition(" ")
    return day if time == MIDNIGHT else f"{day}T{time}"


def _time_text(*, milliseconds: int) -> str:
    # As fastexcel writes a date's time, to the millisecond where it has a
    # fraction
    seconds, fraction = divmod(milliseconds, 1000)
    minutes, second = divmod(seconds, 60)
    hour, minute = divmod(minutes, 60)
    time = f"{hour:02}:{minute:02}:{second:02}"
    return f"{time}.{fraction:03}" if fraction else time
