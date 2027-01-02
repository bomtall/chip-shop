import io
import zipfile
from dataclasses import dataclass
from typing import TYPE_CHECKING
from xml.etree import ElementTree as ET

from fryer.clean.cap_formats import Miscapped, shown_cap, shows_cap
from fryer.clean.error import CleanError
from fryer.clean.sheet_cells import number_text
from fryer.core.sheet_layout import Cell, LayoutError, cell_at
from fryer.core.workbook import XLSX_WORKBOOK
from fryer.core.zip_members import UNREADABLE

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping
    from typing import IO

# Where an XLSX file says which of its parts each sheet is, by the id its list
# of sheets gives it, and which holds its styles, by the end of its type, each
# as a path from its folder, xl, or from the zip's root
RELATIONSHIPS = "xl/_rels/workbook.xml.rels"
STYLES = "/styles"
FOLDER = "xl/"
ROOT = "/"
# The elements and attributes read, by their names without a namespace, as
# both the transitional and the strict namespaces name them so
SHEET, RELATIONSHIP, ROW, CELL = "sheet", "Relationship", "row", "c"
FORMULA, VALUE = "f", "v"
# The number formats cells' styles give, each by its id, and the styles cells
# are given, each by its place among them, with the id of its number format,
# the general one where it gives none, as a cell of no style has the first.
# Each list a child of the style sheet, so a conditional format's number
# format, among the differences it makes, is not taken for a cell's
NUMBER_FORMATS, NUMBER_FORMAT = "numFmts", "numFmt"
CELL_STYLES, STYLE = "cellXfs", "xf"
FORMAT_ID, GENERAL, FIRST_STYLE = "numFmtId", "0", "0"
# A cell whose type is e holds an error, one of s the index of its text among
# the shared strings, and one of n, or of no type, a number, which a style
# may make a date
ERROR, SHARED, NUMBER = "e", "s", "n"
NO_REFERENCE = "a cell with no reference"
UNKEPT = (
    "an error or a formula whose value the file does not keep, which fastexcel"
    " reads as empty"
)
# The text calamine reads as NaN, in any case and with a sign or none, as Rust
# reads a float. fastexcel reads a number of NaN as NaN, which
# fryer.clean.sheet_cells refuses, but a date of NaN as 1899-12-30
NAN_TEXT = "nan"
NAN = (
    "NaN, which is no number, and which fastexcel reads as the date 1899-12-30"
    " where the cell is styled as a date"
)
# What a part that does not read as the XML of a workbook raises
NOT_XML = (KeyError, ET.ParseError, *UNREADABLE)


@dataclass(frozen=True, kw_only=True)
class Unread:
    # A cell fastexcel reads otherwise than its file means, found in the file
    # apart: where it is, as a sheet shows it, as B7, and what it holds, as a
    # refusal says it
    reference: str
    holds: str


@dataclass(frozen=True, kw_only=True)
class Shown:
    # A cell fastexcel reads as the number it holds where its format shows a
    # cap in its place, as 104 under [<104]0.0;[>=104]"104+" shows 104+, which
    # is read as the cap, as an XLS file writes it: where it is, and the cap
    cell: Cell
    text: str


@dataclass(frozen=True, kw_only=True)
class Misread:
    # What fastexcel reads of a sheet otherwise than its file means: the cells
    # that fail the build, and those read as the file shows them, each in the
    # sheet's order
    unread: tuple[Unread, ...]
    shown: tuple[Shown, ...]


def unread_cells(*, data: bytes, sheet: str) -> Misread:
    """Find the cells of an XLSX sheet that fastexcel reads otherwise than it means.

    One holding an error, as #N/A, which a formula may give, or a formula
    whose value the file does not keep, as a file written by a program that
    does not work formulas out may hold, each read as empty; a text whose
    index among the shared strings is no whole number, as -1, 1.0 or abc,
    read as the first; and a number of NaN, which styled as a date reads as
    1899-12-30, as a crafted file may hold them: each fails the build. And a
    number under a format that shows a cap in its place, as 104 under
    [<104]0.0;[>=104]"104+", by its style's number format in the workbook's
    styles, which fastexcel reads as the number, and which is read as the cap
    it shows, as an XLS file writes it, or fails the build where
    fryer.clean.cap_formats finds it miscapped or the cell names no place.
    Called once fastexcel has read the sheet, so its part is readable.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            related = _parsed(data=archive.read(RELATIONSHIPS))
            styles = _capped_styles(archive=archive, related=related)
            part = _part(archive=archive, related=related, sheet=sheet)
            with archive.open(part) as stream:
                found = list(_found(stream=stream, styles=styles))
    except NOT_XML as error:
        raise unreadable(sheet=sheet, error=error) from error
    return Misread(
        unread=tuple(each for each in found if isinstance(each, Unread)),
        shown=tuple(each for each in found if isinstance(each, Shown)),
    )


def unreadable(*, sheet: str, error: Exception) -> CleanError:
    # What a sheet whose XML does not read fails with, in XLSX or ODS
    msg = f"the XML of sheet {sheet} does not read: {error!r}"
    return CleanError(msg)


def _part(*, archive: zipfile.ZipFile, related: ET.Element, sheet: str) -> str:
    # A workbook fastexcel read names the sheet, and its part, which a crafted
    # file might not: the lookup's KeyError then fails the build
    sheets = {
        element.get("name"): _id(element=element)
        for element in _parsed(data=archive.read(XLSX_WORKBOOK)).iter()
        if _local(name=element.tag) == SHEET
    }
    targets = {
        element.get("Id"): element.get("Target", "")
        for element in _relationships(related=related)
    }
    return _path(target=targets[sheets[sheet]])


def _relationships(*, related: ET.Element) -> list[ET.Element]:
    return [
        element
        for element in related.iter()
        if _local(name=element.tag) == RELATIONSHIP
    ]


def _path(*, target: str) -> str:
    return target.removeprefix(ROOT) if target.startswith(ROOT) else FOLDER + target


def _capped_styles(*, archive: zipfile.ZipFile, related: ET.Element) -> dict[str, str]:
    # Each style whose number format may show a cap, by its place among the
    # styles, as a cell's s gives it, with that format; none where the file
    # has no styles, so every number reads as fastexcel reads it
    targets = [
        element.get("Target", "")
        for element in _relationships(related=related)
        if element.get("Type", "").endswith(STYLES)
    ]
    if not targets:
        return {}
    styles = _parsed(data=archive.read(_path(target=targets[0])))
    formats: dict[str, str] = {}
    for element in _listed(styles=styles, listing=NUMBER_FORMATS, item=NUMBER_FORMAT):
        code = element.get("formatCode", "")
        if shows_cap(code=code):
            formats[element.get(FORMAT_ID, GENERAL)] = code
    given = [
        element.get(FORMAT_ID, GENERAL)
        for element in _listed(styles=styles, listing=CELL_STYLES, item=STYLE)
    ]
    return {
        str(place): formats[number_format]
        for place, number_format in enumerate(given)
        if number_format in formats
    }


def _listed(*, styles: ET.Element, listing: str, item: str) -> list[ET.Element]:
    # The items of a list the style sheet holds as a child of its own
    return [
        element
        for listed in styles
        if _local(name=listed.tag) == listing
        for element in listed
        if _local(name=element.tag) == item
    ]


def _id(*, element: ET.Element) -> str | None:
    # The sheet's relationship, in an attribute named id in the namespace of
    # relationships
    return next(
        (value for name, value in element.items() if _local(name=name) == "id"), None
    )


def _found(*, stream: IO[bytes], styles: Mapping[str, str]) -> Iterator[Unread | Shown]:
    # A row at a time, each forgotten once judged, so a large sheet is read in
    # little memory
    for _, element in ET.iterparse(stream):  # noqa: S314 - expat 2.6 and later, as Python 3.14 has, refuses the entity attacks, and ElementTree fetches no external entity
        name = _local(name=element.tag)
        if name == CELL:
            found = _judged(element=element, styles=styles)
            if found is not None:
                yield found
        if name == ROW:
            element.clear()


def _judged(*, element: ET.Element, styles: Mapping[str, str]) -> Unread | Shown | None:
    held = {_local(name=child.tag): child.text or "" for child in element}
    reference = element.get("r", NO_REFERENCE)
    holds = _holds(element=element, held=held)
    if holds is not None:
        return Unread(reference=reference, holds=holds)
    code = styles.get(element.get("s", FIRST_STYLE))
    value = held.get(VALUE, "")
    if code is None or element.get("t", NUMBER) != NUMBER or not value:
        return None
    return _capped(reference=reference, value=float(value), code=code)


def _capped(*, reference: str, value: float, code: str) -> Unread | Shown | None:
    # A number under a format that may show a cap in its place, read as the
    # cap where it shows one, placed as its reference says
    shown = shown_cap(code=code, value=value)
    if shown is None:
        return None
    if isinstance(shown, Miscapped):
        return Unread(reference=reference, holds=shown.holds)
    try:
        cell = cell_at(reference=reference)
    except LayoutError:
        holds = (
            f"the number {number_text(value=value)} under a format that shows it"
            f" as {shown}, in a cell whose place is not said, so it is read as"
            " neither"
        )
        return Unread(reference=reference, holds=holds)
    return Shown(cell=cell, text=shown)


def _holds(*, element: ET.Element, held: Mapping[str, str]) -> str | None:
    # What a cell holds that fastexcel reads otherwise, or None
    kind = element.get("t", NUMBER)
    value = held.get(VALUE)
    if kind == ERROR or (FORMULA in held and value is None):
        return UNKEPT
    if value is None or value == "":
        # No value, or an empty one, which fastexcel reads as empty
        return None
    if kind == SHARED and not (value.isascii() and value.isdigit()):
        return (
            f"the index {value!r} among the shared strings, which is no whole"
            " number, and which fastexcel reads as the first"
        )
    if kind == NUMBER and value.lower().lstrip("+-") == NAN_TEXT:
        return NAN
    return None


def _parsed(*, data: bytes) -> ET.Element:
    return ET.fromstring(data)  # noqa: S314 - as for iterparse above


def _local(*, name: str) -> str:
    return name.rpartition("}")[2]
