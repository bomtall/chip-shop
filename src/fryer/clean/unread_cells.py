import io
import zipfile
from dataclasses import dataclass
from typing import TYPE_CHECKING
from xml.etree import ElementTree as ET

from fryer.clean.error import CleanError
from fryer.core.workbook import XLSX_WORKBOOK
from fryer.core.zip_members import UNREADABLE

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import IO

# Where an XLSX file says which of its parts each sheet is, by the id its list
# of sheets gives it, as a path from its folder, xl, or from the zip's root
RELATIONSHIPS = "xl/_rels/workbook.xml.rels"
FOLDER = "xl/"
ROOT = "/"
# The elements and attributes read, by their names without a namespace, as
# both the transitional and the strict namespaces name them so
SHEET, RELATIONSHIP, ROW, CELL = "sheet", "Relationship", "row", "c"
FORMULA, VALUE = "f", "v"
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


def unread_cells(*, data: bytes, sheet: str) -> list[Unread]:
    """Find the cells of an XLSX sheet that fastexcel reads otherwise than it means.

    One holding an error, as #N/A, which a formula may give, or a formula
    whose value the file does not keep, as a file written by a program that
    does not work formulas out may hold, each read as empty; a text whose
    index among the shared strings is no whole number, as -1, 1.0 or abc,
    read as the first; and a number of NaN, which styled as a date reads as
    1899-12-30, as a crafted file may hold them. Called once fastexcel has
    read the sheet, so its part is readable.
    """
    try:
        with (
            zipfile.ZipFile(io.BytesIO(data)) as archive,
            archive.open(_part(archive=archive, sheet=sheet)) as stream,
        ):
            unread = list(_unread(stream=stream))
    except NOT_XML as error:
        raise unreadable(sheet=sheet, error=error) from error
    return unread


def unreadable(*, sheet: str, error: Exception) -> CleanError:
    # What a sheet whose XML does not read fails with, in XLSX or ODS
    msg = f"the XML of sheet {sheet} does not read: {error!r}"
    return CleanError(msg)


def _part(*, archive: zipfile.ZipFile, sheet: str) -> str:
    # A workbook fastexcel read names the sheet, and its part, which a crafted
    # file might not: the lookup's KeyError then fails the build
    sheets = {
        element.get("name"): _id(element=element)
        for element in _parsed(data=archive.read(XLSX_WORKBOOK)).iter()
        if _local(name=element.tag) == SHEET
    }
    targets = {
        element.get("Id"): element.get("Target", "")
        for element in _parsed(data=archive.read(RELATIONSHIPS)).iter()
        if _local(name=element.tag) == RELATIONSHIP
    }
    target = targets[sheets[sheet]]
    return target.removeprefix(ROOT) if target.startswith(ROOT) else FOLDER + target


def _id(*, element: ET.Element) -> str | None:
    # The sheet's relationship, in an attribute named id in the namespace of
    # relationships
    return next(
        (value for name, value in element.items() if _local(name=name) == "id"), None
    )


def _unread(*, stream: IO[bytes]) -> Iterator[Unread]:
    # A row at a time, each forgotten once judged, so a large sheet is read in
    # little memory
    for _, element in ET.iterparse(stream):  # noqa: S314 - expat 2.6 and later, as Python 3.14 has, refuses the entity attacks, and ElementTree fetches no external entity
        name = _local(name=element.tag)
        if name == CELL:
            holds = _holds(element=element)
            if holds is not None:
                yield Unread(reference=element.get("r", NO_REFERENCE), holds=holds)
        if name == ROW:
            element.clear()


def _holds(*, element: ET.Element) -> str | None:
    # What a cell holds that fastexcel reads otherwise, or None
    held = {_local(name=child.tag): child.text or "" for child in element}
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
