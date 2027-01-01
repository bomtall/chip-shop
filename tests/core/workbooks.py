import io
import zipfile
from dataclasses import dataclass
from datetime import date, datetime
from typing import TYPE_CHECKING
from xml.sax.saxutils import escape, quoteattr

from fryer.core.sheet_layout import Cell, cell_at
from fryer.core.workbook import WorkbookFormat

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# Every format a workbook may be in, for a test to run in each
FORMATS = list(WorkbookFormat)

# Tiny synthetic workbooks, written as XLSX and ODS from XML text, so no
# writer of spreadsheets is needed: an XLSX file's text in shared strings and
# its dates as numbers styled as dates, as Excel writes them, and an ODS
# file's empty rows to the sheet's end, as LibreOffice writes them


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
    # An ODS time of day or duration, as PT08H34M00S
    text: str


@dataclass(frozen=True, kw_only=True)
class Markup:
    # An ODS cell's text as LibreOffice writes it, where a str is written as
    # its characters: the XML of its paragraphs, each a <text:p>, a run of
    # spaces in one as <text:s/>, a tab as <text:tab/> and a line break as
    # <text:line-break/>
    xml: str


@dataclass(frozen=True, kw_only=True)
class Crafted:
    # An XLSX cell as no writer writes one, as a crafted file may hold it: its
    # attributes after its reference and the XML within it, as given, such as
    # t="b" and <v>2</v> for a flag of 2, or s="1" and <v>1e10</v> for a
    # number styled as a date too far from 1900 to be one
    attributes: str
    xml: str


Value = str | bool | int | float | date | Error | Formula | Duration | Markup | Crafted


@dataclass(frozen=True, kw_only=True)
class Sheet:
    name: str
    # Each cell by its reference, as A6
    cells: Mapping[str, Value]
    # The cells merged across one row, each as H4:I4
    merged: tuple[str, ...] = ()


def workbook(*, form: WorkbookFormat, sheets: Sequence[Sheet]) -> bytes:
    return xlsx(sheets=sheets) if form == WorkbookFormat.XLSX else ods(sheets=sheets)


def zipped(*, members: Mapping[str, str | bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data in members.items():
            archive.writestr(name, data)
    return buffer.getvalue()


def members_of(*, data: bytes) -> dict[str, bytes]:
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


# XLSX

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
RELATIONS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PACKAGE = "http://schemas.openxmlformats.org/package/2006/relationships"
TYPES = "http://schemas.openxmlformats.org/package/2006/content-types"
PARTS = "application/vnd.openxmlformats-officedocument.spreadsheetml"
HEAD = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
# Excel counts days from 1899-12-30; the styles are general, a date and a
# date with its time, by their built-in number formats
EPOCH = datetime(1899, 12, 30)  # noqa: DTZ001 - a day count, which has no zone
DATE_STYLE, DATETIME_STYLE = 1, 2
STYLES = (
    f'{HEAD}<styleSheet xmlns="{MAIN}"><fonts count="1"><font/></fonts>'
    '<fills count="1"><fill/></fills><borders count="1"><border/></borders>'
    '<cellStyleXfs count="1"><xf numFmtId="0"/></cellStyleXfs><cellXfs count="3">'
    '<xf numFmtId="0"/><xf numFmtId="14" applyNumberFormat="1"/>'
    '<xf numFmtId="22" applyNumberFormat="1"/></cellXfs></styleSheet>'
)


def xlsx(*, sheets: Sequence[Sheet]) -> bytes:
    texts: list[str] = []
    parts = {
        f"xl/worksheets/sheet{number}.xml": _worksheet(sheet=sheet, texts=texts)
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
            "xl/styles.xml": STYLES,
            "xl/sharedStrings.xml": (
                f'{HEAD}<sst xmlns="{MAIN}" count="{len(texts)}"'
                f' uniqueCount="{len(texts)}">{strings}</sst>'
            ),
            **parts,
        }
    )


def _worksheet(*, sheet: Sheet, texts: list[str]) -> str:
    rows: dict[int, list[str]] = {}
    for reference, value in sorted(
        sheet.cells.items(), key=lambda each: _order(cell=cell_at(reference=each[0]))
    ):
        rows.setdefault(cell_at(reference=reference).row, []).append(
            _xlsx_cell(reference=reference, value=value, texts=texts)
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


def _xlsx_cell(*, reference: str, value: Value, texts: list[str]) -> str:
    match value:
        case str():
            if value not in texts:
                texts.append(value)
            kind, inner = ' t="s"', f"<v>{texts.index(value)}</v>"
        case bool():
            kind, inner = ' t="b"', f"<v>{int(value)}</v>"
        case int() | float():
            kind, inner = "", f"<v>{_number(value=value)}</v>"
        case date():
            style = DATETIME_STYLE if isinstance(value, datetime) else DATE_STYLE
            kind, inner = f' s="{style}"', f"<v>{_days(value=value)!r}</v>"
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


def _days(*, value: date) -> float:
    # Since Excel's epoch, a time of day as a fraction of one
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
COVERED = "<table:covered-table-cell/>"


def ods(*, sheets: Sequence[Sheet]) -> bytes:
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
        case Markup():
            return (
                f'<table:table-cell office:value-type="string"{extra}>{value.xml}'
                "</table:table-cell>"
            )
        case Crafted():
            # An XLSX file's XML, which an ODS file does not write
            msg = f"an ODS file writes no {type(value).__name__}"
            raise ValueError(msg)
    return (
        f'<table:table-cell office:value-type="{kind}"{held}{extra}>'
        f"<text:p>{escape(shown)}</text:p></table:table-cell>"
    )


def _order(*, cell: Cell) -> tuple[int, int]:
    # Row by row, each from its first column, as a sheet's XML lists cells
    return cell.row, cell.column


def _number(*, value: float) -> str:
    # The shortest text that reads back as the number, as a file keeps one
    return repr(value) if isinstance(value, float) else str(value)
