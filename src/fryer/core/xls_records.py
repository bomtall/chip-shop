import io
import itertools
import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING

from xlrd.compdoc import CompDoc

if TYPE_CHECKING:
    from collections.abc import Iterator

# The records read, by their numbers in the BIFF8 specification, and the
# header before each, its number and its size
BOF, EOF, BOUNDSHEET, DIMENSIONS = 0x0809, 0x000A, 0x0085, 0x0200
HEADER = struct.Struct("<2H")
# A BOUNDSHEET's type of sheet for a worksheet, the only kind xlrd counts
WORKSHEET_TYPE = 0x00
# How a DIMENSIONS record is laid out, by its size, as calamine reads it: the
# first row, one past the last, the first column and one past the last, in
# two bytes each as before BIFF8, or the rows in four, with two bytes after
# them that some programs make four
DIMENSION_LAYOUTS = {10: "<4H", 14: "<2I2H2x", 16: "<2I2H4x"}


@dataclass(frozen=True, kw_only=True)
class Record:
    # One record of the stream: its number, and what follows its header
    kind: int
    body: bytes


@dataclass(frozen=True, kw_only=True)
class Listed:
    # A sheet as its BOUNDSHEET record lists it: where its records start in
    # the stream, and its type
    start: int
    kind: int


@dataclass(frozen=True, kw_only=True)
class Bounds:
    # A sheet's DIMENSIONS, by its place in the list of sheets from 1: its
    # first row and column holding anything, counted from 0, and one past the
    # last of each
    sheet: int
    first_row: int
    rows_end: int
    first_column: int
    columns_end: int


def workbook_stream(*, data: bytes) -> bytes:
    # The stream of records of an XLS file xlrd has read, named Workbook by
    # Excel 97 on and Book before, as xlrd and calamine find it; nothing
    # where neither is, so no record reads
    document = CompDoc(data, logfile=io.StringIO())
    return (
        document.get_named_stream("Workbook")
        or document.get_named_stream("Book")
        or b""
    )


def listed_sheets(*, stream: bytes) -> list[Listed]:
    """List every sheet the workbook's own records name, of whatever type.

    Read from the stream's start to the first EOF, as calamine reads them.
    A record that does not read raises struct.error or an IndexError.
    """
    records = _records(stream=stream, start=0)
    return [
        Listed(start=struct.unpack_from("<I", record.body)[0], kind=record.body[5])
        for record in itertools.takewhile(lambda record: record.kind != EOF, records)
        if record.kind == BOUNDSHEET
    ]


def sheet_records(*, stream: bytes, start: int) -> Iterator[Record]:
    """Give a sheet's own records, from where its BOUNDSHEET says it starts.

    As calamine reads them: to the first EOF outside a substream, the first
    BOF the sheet's own and any after it a substream's, as a chart drawn on
    the sheet, whose records to its own EOF are passed over. A stream that
    ends first raises struct.error.
    """
    records = _records(stream=stream, start=start)
    nested, opened = 0, False
    while True:
        record = next(records)
        if nested:
            nested += (record.kind == BOF) - (record.kind == EOF)
        elif record.kind == EOF:
            return
        elif record.kind == BOF and opened:
            nested = 1
        else:
            opened = opened or record.kind == BOF
            yield record


def sheet_bounds(*, stream: bytes) -> list[Bounds]:
    """Read every DIMENSIONS record of every sheet listed, as calamine reads each.

    A record of a size calamine does not read raises a KeyError.
    """
    return [
        _bounds(sheet=number, body=record.body)
        for number, listed in enumerate(listed_sheets(stream=stream), start=1)
        for record in sheet_records(stream=stream, start=listed.start)
        if record.kind == DIMENSIONS
    ]


def _bounds(*, sheet: int, body: bytes) -> Bounds:
    first_row, rows_end, first_column, columns_end = struct.unpack(
        DIMENSION_LAYOUTS[len(body)], body
    )
    return Bounds(
        sheet=sheet,
        first_row=first_row,
        rows_end=rows_end,
        first_column=first_column,
        columns_end=columns_end,
    )


def _records(*, stream: bytes, start: int) -> Iterator[Record]:
    # Each record from start on, with no end but the stream's, past which a
    # header raises struct.error
    at = start
    while True:
        kind, size = HEADER.unpack_from(stream, at)
        end = at + HEADER.size + size
        yield Record(kind=kind, body=stream[at + HEADER.size : end])
        at = end
