import io
import zipfile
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
# A cell whose type is e holds an error
ERROR = "e"
NO_REFERENCE = "a cell with no reference"
# What a part that does not read as the XML of a workbook raises
NOT_XML = (KeyError, ET.ParseError, *UNREADABLE)


def unread_cells(*, data: bytes, sheet: str) -> list[str]:
    """Find the cells of an XLSX sheet that fastexcel reads as empty and are not.

    One holding an error, as #N/A, which a formula may give, or a formula
    whose value the file does not keep, as a file written by a program that
    does not work formulas out may hold. Each is named as a sheet shows it,
    as B7. Called once fastexcel has read the sheet, so its part is readable.
    """
    try:
        with (
            zipfile.ZipFile(io.BytesIO(data)) as archive,
            archive.open(_part(archive=archive, sheet=sheet)) as stream,
        ):
            unread = list(_unread(stream=stream))
    except NOT_XML as error:
        msg = f"the XML of sheet {sheet} does not read: {error!r}"
        raise CleanError(msg) from error
    return unread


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


def _unread(*, stream: IO[bytes]) -> Iterator[str]:
    # A row at a time, each forgotten once judged, so a large sheet is read in
    # little memory
    for _, element in ET.iterparse(stream):  # noqa: S314 - expat 2.6 and later, as Python 3.14 has, refuses the entity attacks, and ElementTree fetches no external entity
        name = _local(name=element.tag)
        if name == CELL:
            held = {_local(name=child.tag) for child in element}
            if element.get("t") == ERROR or (FORMULA in held and VALUE not in held):
                yield element.get("r", NO_REFERENCE)
        if name == ROW:
            element.clear()


def _parsed(*, data: bytes) -> ET.Element:
    return ET.fromstring(data)  # noqa: S314 - as for iterparse above


def _local(*, name: str) -> str:
    return name.rpartition("}")[2]
