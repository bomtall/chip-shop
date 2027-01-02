import io
import zipfile
from xml.parsers import expat

from fryer.clean.error import CleanError
from fryer.clean.unread_cells import Unread
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import ODS_CONTENT
from fryer.core.zip_members import UNREADABLE

# The elements and attributes read, each named as expat names it, its
# namespace, a space, then its name, as ODF names every one in its own
TABLE = "urn:oasis:names:tc:opendocument:xmlns:table:1.0 "
OFFICE = "urn:oasis:names:tc:opendocument:xmlns:office:1.0 "
SHEET, NAME, ROW = TABLE + "table", TABLE + "name", TABLE + "table-row"
CELLS = frozenset({TABLE + "table-cell", TABLE + "covered-table-cell"})
ROWS_REPEATED = TABLE + "number-rows-repeated"
COLUMNS_REPEATED = TABLE + "number-columns-repeated"
VALUE_TYPE, BOOLEAN_VALUE = OFFICE + "value-type", OFFICE + "boolean-value"
TIME, BOOLEAN = "time", "boolean"
# A boolean as LibreOffice writes one. ODS allows 1 and 0 too, as XML
# Schema's boolean does, but fastexcel reads 1 as false, and reading it as
# true would need a cell's text given after fastexcel reads it, which nothing
# else needs, so both are refused, as is anything ODS does not allow, as TRUE
BOOLEANS = frozenset({"true", "false"})
TIMED = (
    "a time of day or a duration, which is not read, however it is written, as"
    " fastexcel reads one as empty unless written in full, as PT08H34M00S"
)
# How what the walk finds is written in a file whose first bytes are those of
# its declaration, as UTF-8 and every encoding that keeps ASCII write them: a
# time or a boolean by its type, the word alone between quotes, "time", and a
# repeat by the word repeated, as table:number-rows-repeated="3", unless
# through a reference to a character, as &#116;, or to an entity that a
# declaration of them names, which comes before the first element, as the
# references XML names itself give no letter or digit
DECLARATION, DECLARED, MARKUP = b"<?xml", b"?>", b"<"
# What may follow the first < after the declaration where it opens no
# element: a declaration of entities, or a comment or an instruction, which
# may come before one
NOT_ELEMENTS = (b"!", b"?")
CHARACTER = b"&#"
TYPES, QUOTES = (b"time", b"boolean"), (b'"', b"'")
REPEATED, COUNTED, QUOTE = b"repeated", b'-repeated="', b'"'
# What a file that does not read as the XML of an ODS workbook raises
NOT_XML = (KeyError, expat.ExpatError, *UNREADABLE)


def ods_unread(*, data: bytes, sheet: str) -> list[Unread]:
    """Find the cells of an ODS sheet that fastexcel reads otherwise than it means.

    One holding a time of day or a duration, as every one is refused, which
    fastexcel reads as empty unless written in full, as PT1H or PT100H00M00S
    are not; a boolean written other than as true or false, which it may read
    as false; and a cell or a row repeated 0 times, or any number but a whole
    one from 1, which it reads as no cell, or no row, the rows below it moving
    up, as a crafted file may hold them. Each is named as a sheet shows it,
    as B7, a row by its first cell. Called once fastexcel has read the sheet,
    so the file is readable.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            content = archive.read(ODS_CONTENT)
        if _plain(content=content):
            return []
        walk = _Walk(sheet=sheet)
        parser = expat.ParserCreate(namespace_separator=" ")
        parser.StartElementHandler = walk.start
        parser.Parse(content, True)  # noqa: FBT003 - expat's own flag, that no more follows
    except NOT_XML as error:
        msg = f"the XML of sheet {sheet} does not read: {error!r}"
        raise CleanError(msg) from error
    return walk.found()


def _plain(*, content: bytes) -> bool:
    # Whether the XML, every sheet's, can hold nothing the walk finds, told
    # from its bytes in a few passes, far faster than a walk, which takes
    # longer than fastexcel's four reads, so a file that holds none, as no real
    # one looked at does, is not walked: written none of the ways above, and
    # every repeat a count from 1 in double quotes
    return (
        _declared_alone(content=content)
        and CHARACTER not in content
        and not any(_quoted(content=content, word=word) for word in TYPES)
        and _counted(content=content)
    )


def _declared_alone(*, content: bytes) -> bool:
    # Whether the file starts with its declaration, and an element follows it
    declared = content.find(DECLARED)
    if not content.startswith(DECLARATION) or declared < 0:
        return False
    first = content.find(MARKUP, declared)
    return first >= 0 and content[first + 1 : first + 2] not in NOT_ELEMENTS


def _quoted(*, content: bytes, word: bytes) -> bool:
    # Whether the word stands alone between quotes anywhere
    at = content.find(word)
    while at >= 0:
        before = content[at - 1 : at]
        if before in QUOTES and content[at + len(word) : at + len(word) + 1] == before:
            return True
        at = content.find(word, at + len(word))
    return False


def _counted(*, content: bytes) -> bool:
    # Whether each repeated is a repeat's count from 1 in double quotes
    at = content.find(REPEATED)
    while at >= 0:
        start = at - 1
        if not content.startswith(COUNTED, start):
            return False
        opened = start + len(COUNTED)
        closed = content.find(QUOTE, opened)
        count = content[opened:closed]
        if closed < 0 or not (count.isdigit() and int(count) > 0):
            return False
        at = content.find(REPEATED, closed)
    return True


class _Walk:
    # The rows of the sheet read and their cells, in order, each's place
    # counted from the repeats before it, and what is found among them. The
    # sheet ends where another starts, as fastexcel ends it, even one within
    # a cell of it

    def __init__(self, *, sheet: str) -> None:
        self._sheet = sheet
        self._within = False
        self._row = 0
        self._next_row = 1
        self._next_column = 1
        self._found: list[Unread] = []

    def found(self) -> list[Unread]:
        return self._found

    def start(self, name: str, attributes: dict[str, str], /) -> None:
        # Called by expat, as it calls a handler, at each element's start
        if name == SHEET:
            self._within = attributes.get(NAME) == self._sheet
        elif self._within and name == ROW:
            self._row = self._next_row
            self._next_column = 1
            self._next_row += self._repeats(
                attributes=attributes,
                key=ROWS_REPEATED,
                what="the start of a row",
                column=1,
            )
        elif self._within and self._row and name in CELLS:
            # Once a row has started, as a cell before any has no place
            self._cell(attributes=attributes)

    def _cell(self, *, attributes: dict[str, str]) -> None:
        kind = attributes.get(VALUE_TYPE)
        written = attributes.get(BOOLEAN_VALUE, "")
        if kind == TIME:
            self._find(column=self._next_column, holds=TIMED)
        elif kind == BOOLEAN and written not in BOOLEANS:
            self._find(
                column=self._next_column,
                holds=(
                    f"a boolean written {written!r}, not true or false, which"
                    " fastexcel may read as false"
                ),
            )
        self._next_column += self._repeats(
            attributes=attributes,
            key=COLUMNS_REPEATED,
            what="a cell",
            column=self._next_column,
        )

    def _repeats(
        self, *, attributes: dict[str, str], key: str, what: str, column: int
    ) -> int:
        # How many times a row or a cell is repeated, once where not said; a
        # count ODS does not allow is found, and counted as once so the rest
        # are named where they stand
        written = attributes.get(key)
        if written is None:
            return 1
        digits = written.removeprefix("+")
        if digits.isascii() and digits.isdigit() and int(digits) > 0:
            return int(digits)
        self._find(
            column=column,
            holds=(
                f"{what} repeated {written!r} times, where ODS repeats one a whole"
                " number of times from 1, and fastexcel reads 0 times as none"
            ),
        )
        return 1

    def _find(self, *, column: int, holds: str) -> None:
        reference = Cell(row=self._row, column=column).reference()
        self._found.append(Unread(reference=reference, holds=holds))
