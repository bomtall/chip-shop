import io
import itertools
import struct
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, time
from enum import StrEnum, auto
from typing import TYPE_CHECKING
from xml.sax.saxutils import escape, quoteattr

from fryer.clean.xls_unread import EMPTY_TEXT, FORMULA, NOT_A_NUMBER
from fryer.core.sheet_layout import Cell, cell_at, column_letters
from fryer.core.workbook import COMPOUND_FILE, WorkbookFormat
from fryer.core.xls_records import BOF, BOUNDSHEET, DIMENSIONS, EOF, WORKSHEET_TYPE

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# Every format a workbook may be in, for a test to run in each
FORMATS = list(WorkbookFormat)

# Tiny synthetic workbooks, written as XLSX and ODS from XML text and as XLS
# from its binary records, so no writer of spreadsheets is needed: an XLSX or
# XLS file's text in shared strings and its dates and times of day as numbers
# styled as dates or times, as Excel writes them, and an ODS file's empty rows
# to the sheet's end, as LibreOffice writes them


@dataclass(frozen=True, kw_only=True)
class Error:
    # A cell holding an error, as a formula gives one: #N/A, or Err:502
    text: str


@dataclass(frozen=True, kw_only=True)
class Formula:
    # A formula and the number the file keeps as its value, or None for none
    formula: str
    value: float | None


@dataclass(frozen=True, kw_only=True)
class Duration:
    # An ODS time of day or duration as written, as PT08H34M00S, or otherwise,
    # as PT1H
    text: str


@dataclass(frozen=True, kw_only=True)
class Markup:
    # An ODS cell's text as LibreOffice writes it, where a str is written as
    # its characters: the XML of its paragraphs, each a <text:p>, a run of
    # spaces in one as <text:s/>, a tab as <text:tab/> and a line break as
    # <text:line-break/>
    xml: str


@dataclass(frozen=True, kw_only=True)
class Formatted:
    # An XLSX or XLS number under a number format of its own, as Excel writes
    # one, such as [<104]0.0;[>=104]"104+", which shows 104 as 104+
    value: float
    format: str


# The format NHS England's referral to treatment gives a median or a
# percentile wait in its XLSX files: to one decimal place under 104 weeks, the
# last band's end, and 104+ from it
CAPPED = '[<104]0.0;[>=104]"104+"'


@dataclass(frozen=True, kw_only=True)
class Crafted:
    # An XLSX or ODS cell as no writer writes one, as a crafted file may hold
    # it: its attributes, after its reference in XLSX, and the XML within it,
    # as given, such as t="b" and <v>2</v> for an XLSX flag of 2, or s="1"
    # and <v>1e10</v> for a number styled as a date too far from 1900 to be
    # one, or office:value-type="boolean" office:boolean-value="1" for an ODS
    # flag written 1
    attributes: str
    xml: str


Value = (
    str
    | bool
    | int
    | float
    | date
    | time
    | Error
    | Formula
    | Duration
    | Markup
    | Formatted
    | Crafted
)


@dataclass(frozen=True, kw_only=True)
class Sheet:
    name: str
    # Each cell by its reference, as A6
    cells: Mapping[str, Value]
    # The cells merged across one row, each as H4:I4
    merged: tuple[str, ...] = ()


def cells_of(*, rows: Sequence[Sequence[Value | None]]) -> dict[str, Value]:
    # A sheet's cells from its rows, each row's fields from A, a field of None
    # no cell
    return {
        f"{column_letters(column=column)}{row}": value
        for row, fields in enumerate(rows, 1)
        for column, value in enumerate(fields, 1)
        if value is not None
    }


def formats_of(*, sheets: Sequence[Sheet]) -> list[str]:
    # Each number format a cell is given, once, in the order first given, each
    # styled and numbered from the first after the built-in ones
    return list(
        dict.fromkeys(
            value.format
            for sheet in sheets
            for value in sheet.cells.values()
            if isinstance(value, Formatted)
        )
    )


def workbook(*, form: WorkbookFormat, sheets: Sequence[Sheet]) -> bytes:
    match form:
        case WorkbookFormat.XLSX:
            return xlsx(sheets=sheets)
        case WorkbookFormat.ODS:
            return ods(sheets=sheets)
        case WorkbookFormat.XLS:
            return xls(sheets=sheets)


def zipped(*, members: Mapping[str, str | bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data in members.items():
            archive.writestr(name, data)
    return buffer.getvalue()


def members_of(*, data: bytes) -> dict[str, bytes]:
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


def changed(*, data: bytes, member: str, old: str, new: str) -> bytes:
    # An XLSX or ODS file with one member's text changed once, as a crafted
    # file may hold what no writer here writes
    members = members_of(data=data)
    text = members[member].decode()
    assert text.count(old) == 1
    return zipped(members={**members, member: text.replace(old, new)})


class Timed(StrEnum):
    # What a number styled as a date or a time stands for, each by its own
    # style in XLSX and XLS
    DATE = auto()
    DATETIME = auto()
    TIME = auto()


# XLSX

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
RELATIONS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PACKAGE = "http://schemas.openxmlformats.org/package/2006/relationships"
TYPES = "http://schemas.openxmlformats.org/package/2006/content-types"
PARTS = "application/vnd.openxmlformats-officedocument.spreadsheetml"
HEAD = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
# Excel counts days from 1899-12-30, a time of day as a fraction of one; the
# styles are general, a date, a date with its time and a time of day, by
# their built-in number formats, then one for each format a cell is given,
# numbered from the first Excel gives a format of a file's own, in XLSX as in
# XLS
EPOCH = datetime(1899, 12, 30)  # noqa: DTZ001 - a day count, which has no zone
DATE_STYLE, DATETIME_STYLE, TIME_STYLE = 1, 2, 3
BUILT_IN_STYLES = (
    '<xf numFmtId="0"/><xf numFmtId="14" applyNumberFormat="1"/>'
    '<xf numFmtId="22" applyNumberFormat="1"/>'
    '<xf numFmtId="21" applyNumberFormat="1"/>'
)
XLSX_STYLES = {
    Timed.DATE: DATE_STYLE,
    Timed.DATETIME: DATETIME_STYLE,
    Timed.TIME: TIME_STYLE,
}
FORMATTED_STYLE = TIME_STYLE + 1
OWN_FORMAT = 164


def xlsx(*, sheets: Sequence[Sheet]) -> bytes:
    texts: list[str] = []
    formats = formats_of(sheets=sheets)
    parts = {
        f"xl/worksheets/sheet{number}.xml": _worksheet(
            sheet=sheet, texts=texts, formats=formats
        )
        for number, sheet in enumerate(sheets, start=1)
    }
    listed = "".join(
        f'<sheet name={quoteattr(sheet.name)} sheetId="{number}" r:id="rId{number}"/>'
        for number, sheet in enumerate(sheets, start=1)
    )
    related = "".join(
        f'<Relationship Id="rId{number}" Type="{RELATIONS}/worksheet"'
        f' Target="worksheets/sheet{number}.xml"/>'
        for number in range(1, len(sheets) + 1)
    )
    strings = "".join(
        f'<si><t xml:space="preserve">{escape(text)}</t></si>' for text in texts
    )
    overrides = "".join(
        f'<Override PartName="/{part}" ContentType="{PARTS}.worksheet+xml"/>'
        for part in parts
    )
    return zipped(
        members={
            "[Content_Types].xml": (
                f'{HEAD}<Types xmlns="{TYPES}"><Default Extension="rels"'
                ' ContentType="application/vnd.openxmlformats-package.relationships'
                '+xml"/><Default Extension="xml" ContentType="application/xml"/>'
                '<Override PartName="/xl/workbook.xml"'
                f' ContentType="{PARTS}.sheet.main+xml"/>{overrides}</Types>'
            ),
            "_rels/.rels": (
                f'{HEAD}<Relationships xmlns="{PACKAGE}"><Relationship Id="rId1"'
                f' Type="{RELATIONS}/officeDocument" Target="xl/workbook.xml"/>'
                "</Relationships>"
            ),
            "xl/workbook.xml": (
                f'{HEAD}<workbook xmlns="{MAIN}" xmlns:r="{RELATIONS}">'
                f"<sheets>{listed}</sheets></workbook>"
            ),
            "xl/_rels/workbook.xml.rels": (
                f'{HEAD}<Relationships xmlns="{PACKAGE}">{related}'
                f'<Relationship Id="rIdStyles" Type="{RELATIONS}/styles"'
                ' Target="styles.xml"/><Relationship Id="rIdStrings"'
                f' Type="{RELATIONS}/sharedStrings" Target="sharedStrings.xml"/>'
                "</Relationships>"
            ),
            "xl/styles.xml": _styles(formats=formats),
            "xl/sharedStrings.xml": (
                f'{HEAD}<sst xmlns="{MAIN}" count="{len(texts)}"'
                f' uniqueCount="{len(texts)}">{strings}</sst>'
            ),
            **parts,
        }
    )


def _styles(*, formats: Sequence[str]) -> str:
    # Its own formats, if any, listed first, as a style sheet lists them
    own = "".join(
        f'<numFmt numFmtId="{OWN_FORMAT + place}" formatCode={quoteattr(code)}/>'
        for place, code in enumerate(formats)
    )
    listed = f'<numFmts count="{len(formats)}">{own}</numFmts>' if formats else ""
    formatted = "".join(
        f'<xf numFmtId="{OWN_FORMAT + place}" applyNumberFormat="1"/>'
        for place in range(len(formats))
    )
    return (
        f'{HEAD}<styleSheet xmlns="{MAIN}">{listed}<fonts count="1"><font/></fonts>'
        '<fills count="1"><fill/></fills><borders count="1"><border/></borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0"/></cellStyleXfs>'
        f'<cellXfs count="{FORMATTED_STYLE + len(formats)}">{BUILT_IN_STYLES}'
        f"{formatted}</cellXfs></styleSheet>"
    )


def _worksheet(*, sheet: Sheet, texts: list[str], formats: Sequence[str]) -> str:
    rows: dict[int, list[str]] = {}
    for reference, value in sorted(
        sheet.cells.items(), key=lambda each: _order(cell=cell_at(reference=each[0]))
    ):
        rows.setdefault(cell_at(reference=reference).row, []).append(
            _xlsx_cell(reference=reference, value=value, texts=texts, formats=formats)
        )
    data = "".join(
        f'<row r="{row}">{"".join(cells)}</row>' for row, cells in rows.items()
    )
    merged = "".join(f'<mergeCell ref="{each}"/>' for each in sheet.merged)
    merges = f'<mergeCells count="{len(sheet.merged)}">{merged}</mergeCells>'
    return (
        f'{HEAD}<worksheet xmlns="{MAIN}" xmlns:r="{RELATIONS}">'
        f"<sheetData>{data}</sheetData>{merges if sheet.merged else ''}</worksheet>"
    )


def _xlsx_cell(
    *, reference: str, value: Value, texts: list[str], formats: Sequence[str]
) -> str:
    match value:
        case str():
            if value not in texts:
                texts.append(value)
            kind, inner = ' t="s"', f"<v>{texts.index(value)}</v>"
        case bool():
            kind, inner = ' t="b"', f"<v>{int(value)}</v>"
        case int() | float():
            kind, inner = "", f"<v>{_number(value=value)}</v>"
        case date() | time() | Formatted():
            style = _xlsx_style(value=value, formats=formats)
            kind, inner = (
                f' s="{style}"',
                f"<v>{_number(value=styled(value=value))}</v>",
            )
        case Error():
            kind, inner = ' t="e"', f"<f>NA()</f><v>{escape(value.text)}</v>"
        case Formula():
            kept = "" if value.value is None else f"<v>{_number(value=value.value)}</v>"
            kind, inner = "", f"<f>{escape(value.formula)}</f>{kept}"
        case Crafted():
            kind, inner = f" {value.attributes}", value.xml
        case Duration() | Markup():
            # An ODS file's own forms: an XLSX file writes a time as a number
            # styled as one, and its text as characters
            msg = f"an XLSX file writes no {type(value).__name__}"
            raise ValueError(msg)
    return f'<c r="{reference}"{kind}>{inner}</c>'


def _xlsx_style(*, value: date | time | Formatted, formats: Sequence[str]) -> int:
    if isinstance(value, Formatted):
        return FORMATTED_STYLE + formats.index(value.format)
    return XLSX_STYLES[timed(value=value)]


def styled(*, value: date | time | Formatted) -> float:
    # The number a styled cell holds: a date's or a time's days since Excel's
    # epoch, or a number's own
    if isinstance(value, Formatted):
        return value.value
    return days_since_epoch(value=value)


def timed(*, value: date | time) -> Timed:
    if isinstance(value, time):
        return Timed.TIME
    return Timed.DATETIME if isinstance(value, datetime) else Timed.DATE


def days_since_epoch(*, value: date | time) -> float:
    # Since Excel's epoch, a time of day as a fraction of one, and a time of
    # day alone as that fraction
    if isinstance(value, time):
        return days_since_epoch(value=datetime.combine(EPOCH, value)) % 1
    if isinstance(value, datetime):
        return (value - EPOCH).total_seconds() / 86_400
    return (value - EPOCH.date()).days


# ODS

ODS_MIMETYPE = "application/vnd.oasis.opendocument.spreadsheet"
NAMESPACES = (
    'xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0"'
    ' xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0"'
    ' xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"'
    ' xmlns:of="urn:oasis:names:tc:opendocument:xmlns:of:1.2"'
    ' xmlns:calcext="urn:org:documentfoundation:names:experimental:calc:xmlns:'
    'calcext:1.0"'
)
MANIFEST = (
    '<?xml version="1.0" encoding="UTF-8"?><manifest:manifest xmlns:manifest='
    '"urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" manifest:version="1.3">'
    '<manifest:file-entry manifest:full-path="/"'
    f' manifest:media-type="{ODS_MIMETYPE}"/>'
    '<manifest:file-entry manifest:full-path="content.xml"'
    ' manifest:media-type="text/xml"/></manifest:manifest>'
)
# LibreOffice writes the rows after the last that holds anything as one row
# repeated to the sheet's end
REST = (
    '<table:table-row table:number-rows-repeated="1048000">'
    '<table:table-cell table:number-columns-repeated="1024"/></table:table-row>'
)
EMPTY = "<table:table-cell/>"
MARKUP_TYPE = 'office:value-type="string"'
COVERED = "<table:covered-table-cell/>"


def ods(*, sheets: Sequence[Sheet]) -> bytes:
    if formats_of(sheets=sheets):
        # An XLSX or XLS file's own form: an ODS file styles a number by a
        # style of its own, which no test here needs
        msg = "an ODS file here writes no number format of a cell's own"
        raise ValueError(msg)
    tables = "".join(_table(sheet=sheet) for sheet in sheets)
    content = (
        f'<?xml version="1.0" encoding="UTF-8"?><office:document-content {NAMESPACES}'
        ' office:version="1.3"><office:body><office:spreadsheet>'
        f"{tables}</office:spreadsheet></office:body></office:document-content>"
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        # First, and stored, as an ODS file starts
        archive.writestr("mimetype", ODS_MIMETYPE, compress_type=zipfile.ZIP_STORED)
        archive.writestr("META-INF/manifest.xml", MANIFEST, zipfile.ZIP_DEFLATED)
        archive.writestr("content.xml", content, zipfile.ZIP_DEFLATED)
    return buffer.getvalue()


def _table(*, sheet: Sheet) -> str:
    cells = {
        cell_at(reference=reference): value for reference, value in sheet.cells.items()
    }
    # Each merge's first cell spans its columns, and covers the cells after it
    spans = {
        cell_at(reference=first): cell_at(reference=last).column
        for first, _, last in (each.partition(":") for each in sheet.merged)
    }
    covered = {
        Cell(row=start.row, column=column)
        for start, end in spans.items()
        for column in range(start.column + 1, end + 1)
    }
    written = [
        _ods_row(row=row, cells=cells, spans=spans, covered=covered)
        for row in range(1, max((cell.row for cell in cells), default=0) + 1)
    ]
    return (
        f"<table:table table:name={quoteattr(sheet.name)}>{''.join(written)}{REST}"
        "</table:table>"
    )


def _ods_row(
    *,
    row: int,
    cells: Mapping[Cell, Value],
    spans: Mapping[Cell, int],
    covered: set[Cell],
) -> str:
    last = max((cell.column for cell in cells if cell.row == row), default=0)
    written = []
    for column in range(1, last + 1):
        cell = Cell(row=row, column=column)
        value = cells.get(cell)
        end = spans.get(cell)
        spanned = (
            "" if end is None else f' table:number-columns-spanned="{end - column + 1}"'
        )
        if cell in covered:
            written.append(COVERED)
        elif value is None:
            written.append(EMPTY)
        else:
            written.append(_ods_cell(value=value, extra=spanned))
    return f"<table:table-row>{''.join(written) or EMPTY}</table:table-row>"


def _ods_cell(*, value: Value, extra: str) -> str:
    match value:
        case str():
            kind, held, shown = "string", "", value
        case bool():
            kind, shown = "boolean", str(value).upper()
            held = f' office:boolean-value="{str(value).lower()}"'
        case int() | float():
            kind, shown = "float", _number(value=value)
            held = f' office:value="{shown}"'
        case date():
            kind, shown = "date", value.isoformat()
            held = f' office:date-value="{shown}"'
        case time():
            # As LibreOffice writes a time of day, as a duration from midnight
            kind, shown = "time", value.isoformat()
            held = f' office:time-value="{value:PT%HH%MM%SS}"'
        case Error():
            # As LibreOffice writes one: the error's text, beside an empty
            # string as the cell's value
            return (
                '<table:table-cell table:formula="of:=NA()" office:value-type="string"'
                f' office:string-value="" calcext:value-type="error"{extra}>'
                f"<text:p>{escape(value.text)}</text:p></table:table-cell>"
            )
        case Formula():
            kind = "float"
            shown = "" if value.value is None else _number(value=value.value)
            held = f" table:formula={quoteattr('of:=' + value.formula)}" + (
                "" if value.value is None else f' office:value="{shown}"'
            )
        case Duration():
            kind, shown = "time", value.text
            held = f' office:time-value="{value.text}"'
        case Markup() | Crafted():
            # Its XML as given, text of markup a string's
            attributes = value.attributes if isinstance(value, Crafted) else MARKUP_TYPE
            return (
                f"<table:table-cell {attributes}{extra}>{value.xml}</table:table-cell>"
            )
    return (
        f'<table:table-cell office:value-type="{kind}"{held}{extra}>'
        f"<text:p>{escape(shown)}</text:p></table:table-cell>"
    )


# XLS

# An XLS file is a compound file, a little file system of 512-byte sectors,
# holding a stream named Workbook of BIFF8 records, as Excel 97 to 2003 write
# one: first the workbook's own, its strings and styles and a record a sheet
# saying where in the stream that sheet's records start, then each sheet's,
# its cells row by row
SECTOR = 512
# A stream shorter than this is kept in the file's mini stream, which is not
# written here: Excel pads its Workbook stream to it, as this does
MINI_STREAM_CUTOFF = 4096
# How the compound file's table of sectors marks a free one, the end of a
# stream's chain and its own, and how a directory entry points to none
FREE, END_OF_CHAIN, TABLE_SECTOR = 0xFFFFFFFF, 0xFFFFFFFE, 0xFFFFFFFD
NO_ENTRY = 0xFFFFFFFF
# How many of the table's sectors its header lists, and how many entries a
# sector holds, of the table and of the directory
HEADER_ENTRIES, TABLE_ENTRIES, DIRECTORY_ENTRIES = 109, SECTOR // 4, SECTOR // 128
UNUSED_ENTRY, STREAM_ENTRY, ROOT_ENTRY = 0, 2, 5
# The records written, by their numbers in the BIFF8 specification, beside
# those the reader of an XLS sheet's records reads too
CODEPAGE, DATEMODE, FONT, FORMAT, XF = 0x0042, 0x0022, 0x0031, 0x041E, 0x00E0
SST, CONTINUE, MERGEDCELLS = 0x00FC, 0x003C, 0x00E5
LABELSST, NUMBER, BOOLERR = 0x00FD, 0x0203, 0x0205
# What a BOF record starts: the workbook's own records, or a worksheet's
GLOBALS, WORKSHEET = 0x0005, 0x0010
# Text in UTF-16, said by the code page and by a flag before each string
UTF_16, WIDE = 1200, 0x01
# At most so many bytes after a record's header, so the strings run on into
# CONTINUE records
RECORD_LIMIT = 8224
# The styles cells are given, by their place among the XF records, after the
# one every cell's derives from, with the built-in number formats of the XLSX
# styles above: general, a date, a date with its time, and a time of day
STYLE_XF, GENERAL_XF, XLS_DATE_XF, XLS_DATETIME_XF, XLS_TIME_XF = 0, 1, 2, 3, 4
NUMBER_FORMATS = {
    STYLE_XF: 0,
    GENERAL_XF: 0,
    XLS_DATE_XF: 14,
    XLS_DATETIME_XF: 22,
    XLS_TIME_XF: 21,
}
XLS_STYLES = {
    Timed.DATE: XLS_DATE_XF,
    Timed.DATETIME: XLS_DATETIME_XF,
    Timed.TIME: XLS_TIME_XF,
}
# Then one for each number format a cell is given, each written in a FORMAT
# record of its own number
XLS_FORMATTED_XF = XLS_TIME_XF + 1
# Excel's code for each of its errors
ERROR_CODES = {
    "#NULL!": 0x00,
    "#DIV/0!": 0x07,
    "#VALUE!": 0x0F,
    "#REF!": 0x17,
    "#NAME?": 0x1D,
    "#NUM!": 0x24,
    "#N/A": 0x2A,
}
# A formula's value that is no number, in the eight bytes a number's would
# take: 2 for an error, a byte unused and its code, or 3 for the empty text,
# then bytes unused to the last two, which make the eight no number
ERROR_RESULT, EMPTY_RESULT, ERROR_KIND = "<BxB3x", "<B5x", 2
# The token of a formula that is one number, one error or one text, the text
# after it counted and flagged as shared strings are
NUMBER_TOKEN, ERROR_TOKEN, TEXT_TOKEN = 0x1F, 0x1C, 0x17


def xls(*, sheets: Sequence[Sheet]) -> bytes:
    texts: list[str] = []
    formats = formats_of(sheets=sheets)
    bodies = [_xls_sheet(sheet=sheet, texts=texts, formats=formats) for sheet in sheets]
    # Ten point, in twentieths, plain, in the window's own colour and normal
    # weight, with no underline, family or character set
    font = struct.pack("<5H4B", 200, 0, 0x7FFF, 400, 0, 0, 0, 0, 0)
    head = (
        _bof(kind=GLOBALS)
        + _record(kind=CODEPAGE, data=struct.pack("<H", UTF_16))
        + _record(kind=DATEMODE, data=struct.pack("<H", 0))
        + _record(kind=FONT, data=font + _text(text="Arial", count="<B"))
        + b"".join(
            _record(
                kind=FORMAT,
                data=struct.pack("<H", OWN_FORMAT + place)
                + _text(text=code, count="<H"),
            )
            for place, code in enumerate(formats)
        )
        + b"".join(
            _record(kind=XF, data=_style(xf=xf, number_format=number_format))
            for xf, number_format in NUMBER_FORMATS.items()
        )
        + b"".join(
            _record(
                kind=XF,
                data=_style(
                    xf=XLS_FORMATTED_XF + place, number_format=OWN_FORMAT + place
                ),
            )
            for place in range(len(formats))
        )
    )
    given = sum(
        isinstance(value, str) for each in sheets for value in each.cells.values()
    )
    tail = _strings(texts=texts, given=given) + _record(kind=EOF, data=b"")
    # Each sheet's record says where its own records start, after every
    # sheet's record and the strings
    listed = sum(len(_listed(name=sheet.name, start=0)) for sheet in sheets)
    starts = itertools.accumulate(
        (len(body) for body in bodies), initial=len(head) + listed + len(tail)
    )
    sheets_listed = b"".join(
        _listed(name=sheet.name, start=start)
        for sheet, start in zip(sheets, starts, strict=False)
    )
    return _compound(stream=head + sheets_listed + tail + b"".join(bodies))


def _record(*, kind: int, data: bytes) -> bytes:
    return struct.pack("<2H", kind, len(data)) + data


def _bof(*, kind: int) -> bytes:
    # BIFF8, built and dated as Excel 97 writes it
    return _record(
        kind=BOF, data=struct.pack("<4H2I", 0x0600, kind, 0x0DBB, 1996, 0, 6)
    )


def _text(*, text: str, count: str) -> bytes:
    # How many characters, in a byte or two as the record has it, a flag
    # saying they are two bytes each, then the characters
    written = text.encode("utf-16-le")
    return struct.pack(f"{count}B", len(written) // 2, WIDE) + written


def _style(*, xf: int, number_format: int) -> bytes:
    # Locked, as Excel has every cell, in the first font with no border or
    # fill; the first is a style, and the rest derive from it
    flags = 0xFFF5 if xf == STYLE_XF else 0x0001
    return struct.pack("<3H", 0, number_format, flags) + bytes(14)


def _listed(*, name: str, start: int) -> bytes:
    # A visible worksheet, where its records start and its name
    data = struct.pack("<I2B", start, 0, WORKSHEET_TYPE) + _text(text=name, count="<B")
    return _record(kind=BOUNDSHEET, data=data)


def _strings(*, texts: Sequence[str], given: int) -> bytes:
    # How many cells give a string, how many strings there are, then each,
    # in records of at most RECORD_LIMIT bytes parted between strings, as no
    # text a test writes fills a record
    records = [struct.pack("<2I", given, len(texts))]
    for text in texts:
        written = _text(text=text, count="<H")
        if len(records[-1]) + len(written) > RECORD_LIMIT:
            records.append(b"")
        records[-1] += written
    kinds = [SST, *[CONTINUE] * (len(records) - 1)]
    return b"".join(
        _record(kind=kind, data=data) for kind, data in zip(kinds, records, strict=True)
    )


def _xls_sheet(*, sheet: Sheet, texts: list[str], formats: Sequence[str]) -> bytes:
    placed = sorted(
        (
            (cell_at(reference=reference), value)
            for reference, value in sheet.cells.items()
        ),
        key=lambda each: _order(cell=each[0]),
    )
    rows = [cell.row for cell, _ in placed]
    columns = [cell.column for cell, _ in placed]
    # The first row and column holding anything, counted from 0, and one past
    # the last of each
    bounds = (
        struct.pack(
            "<2I3H", min(rows) - 1, max(rows), min(columns) - 1, max(columns), 0
        )
        if placed
        else bytes(14)
    )
    merges = [
        (cell_at(reference=first), cell_at(reference=last))
        for first, _, last in (each.partition(":") for each in sheet.merged)
    ]
    merged = struct.pack("<H", len(merges)) + b"".join(
        struct.pack(
            "<4H", first.row - 1, last.row - 1, first.column - 1, last.column - 1
        )
        for first, last in merges
    )
    return (
        _bof(kind=WORKSHEET)
        + _record(kind=DIMENSIONS, data=bounds)
        + b"".join(
            _xls_cell(cell=cell, value=value, texts=texts, formats=formats)
            for cell, value in placed
        )
        + (_record(kind=MERGEDCELLS, data=merged) if merges else b"")
        + _record(kind=EOF, data=b"")
    )


def _xls_cell(
    *, cell: Cell, value: Value, texts: list[str], formats: Sequence[str]
) -> bytes:
    style = GENERAL_XF
    match value:
        case str():
            if value not in texts:
                texts.append(value)
            kind, held = LABELSST, struct.pack("<I", texts.index(value))
        case bool():
            kind, held = BOOLERR, struct.pack("<2B", int(value), 0)
        case int() | float():
            kind, held = NUMBER, struct.pack("<d", value)
        case date() | time() | Formatted():
            style = _xls_style(value=value, formats=formats)
            kind, held = NUMBER, struct.pack("<d", styled(value=value))
        case Crafted():
            # An XLSX file's XML, which an XLS file does not write
            msg = f"an XLS file writes no {type(value).__name__}"
            raise ValueError(msg)
        case Error():
            # As a formula gives one, the formula the error alone, as =#N/A
            code = _error_code(text=value.text)
            kept = struct.pack(ERROR_RESULT, ERROR_KIND, code) + NOT_A_NUMBER
            tokens = struct.pack("<2B", ERROR_TOKEN, code)
            kind, held = FORMULA, _formula(kept=kept, tokens=tokens)
        case Formula():
            kind, held = FORMULA, _number_formula(value=value)
        case Duration() | Markup():
            # An ODS file's own forms, as for an XLSX file
            msg = f"an XLS file writes no {type(value).__name__}"
            raise ValueError(msg)
    place = struct.pack("<3H", cell.row - 1, cell.column - 1, style)
    return _record(kind=kind, data=place + held)


def _xls_style(*, value: date | time | Formatted, formats: Sequence[str]) -> int:
    if isinstance(value, Formatted):
        return XLS_FORMATTED_XF + formats.index(value.format)
    return XLS_STYLES[timed(value=value)]


def _number_formula(*, value: Formula) -> bytes:
    if value.value is None:
        # The empty text in place of a value, as a program that does not work
        # formulas out writes, the formula written as the empty text too
        kept = struct.pack(EMPTY_RESULT, EMPTY_TEXT) + NOT_A_NUMBER
        tokens = struct.pack("<B", TEXT_TOKEN) + _text(text="", count="<B")
        return _formula(kept=kept, tokens=tokens)
    # Written as the number it gives, as no formula's text is parsed here; a
    # reader reads the value kept
    kept = struct.pack("<d", value.value)
    return _formula(kept=kept, tokens=struct.pack("<B", NUMBER_TOKEN) + kept)


def _formula(*, kept: bytes, tokens: bytes) -> bytes:
    # Its value, no options, four bytes unused, then its tokens, counted
    return kept + struct.pack("<H4xH", 0, len(tokens)) + tokens


def _error_code(*, text: str) -> int:
    if text not in ERROR_CODES:
        # As LibreOffice's Err:502, which only an ODS file keeps
        msg = f"an XLS file writes no error {text}"
        raise ValueError(msg)
    return ERROR_CODES[text]


def _compound(*, stream: bytes) -> bytes:
    # The header, then the table of sectors, the directory and the stream,
    # each in sectors after the last
    padded = stream.ljust(MINI_STREAM_CUTOFF, b"\0")
    count = -(-len(padded) // SECTOR)
    tables = 1
    while tables * TABLE_ENTRIES < tables + 1 + count:
        tables += 1
    first = tables + 1
    entries = [*[TABLE_SECTOR] * tables, END_OF_CHAIN]
    entries += [*range(first + 1, first + count), END_OF_CHAIN]
    entries += [FREE] * (tables * TABLE_ENTRIES - len(entries))
    listed = [*range(tables), *[FREE] * (HEADER_ENTRIES - tables)]
    header = (
        COMPOUND_FILE
        + bytes(16)
        # Version 3, little-endian, of 512-byte sectors and 64-byte mini ones
        + struct.pack("<5H6x", 0x003E, 3, 0xFFFE, 9, 6)
        # No directory sectors counted, as version 3 has it, the table's, the
        # directory's first, no transactions, the cutoff, and no mini table
        # nor more of the table's sectors listed apart
        + struct.pack(
            "<9I",
            0,
            tables,
            tables,
            0,
            MINI_STREAM_CUTOFF,
            END_OF_CHAIN,
            0,
            END_OF_CHAIN,
            0,
        )
        + struct.pack(f"<{HEADER_ENTRIES}I", *listed)
    )
    directory = [
        _entry(name="Root Entry", kind=ROOT_ENTRY, child=1, start=END_OF_CHAIN, size=0),
        _entry(
            name="Workbook",
            kind=STREAM_ENTRY,
            child=NO_ENTRY,
            start=first,
            size=len(padded),
        ),
    ]
    unused = _entry(name="", kind=UNUSED_ENTRY, child=NO_ENTRY, start=0, size=0)
    directory += [unused] * (DIRECTORY_ENTRIES - len(directory))
    return (
        header
        + struct.pack(f"<{len(entries)}I", *entries)
        + b"".join(directory)
        + padded.ljust(count * SECTOR, b"\0")
    )


def _entry(*, name: str, kind: int, child: int, start: int, size: int) -> bytes:
    # Its name, ended by a null, in 64 bytes and counted, its kind, black in
    # the directory's tree, with no siblings, then no class, state or times
    written = (name + "\0").encode("utf-16-le") if name else b""
    return (
        written.ljust(64, b"\0")
        + struct.pack("<H2B3I", len(written), kind, 1, NO_ENTRY, NO_ENTRY, child)
        + bytes(36)
        + struct.pack("<IQ", start, size)
    )


def _order(*, cell: Cell) -> tuple[int, int]:
    # Row by row, each from its first column, as a sheet's XML lists cells
    return cell.row, cell.column


def _number(*, value: float) -> str:
    # The shortest text that reads back as the number, as a file keeps one
    return repr(value) if isinstance(value, float) else str(value)
