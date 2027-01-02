import io
import zipfile
from dataclasses import dataclass
from typing import TYPE_CHECKING
from xml.parsers import expat

from fryer.clean.unread_cells import Unread, unreadable
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import ODS_CONTENT
from fryer.core.zip_members import UNREADABLE

if TYPE_CHECKING:
    from collections.abc import Mapping

TABLE = "urn:oasis:names:tc:opendocument:xmlns:table:1.0"
OFFICE = "urn:oasis:names:tc:opendocument:xmlns:office:1.0"
# expat, asked for prefixes, names each element and attribute by its
# namespace, its name and its prefix, each after a space, where it has them
PARTS = " "


@dataclass(frozen=True, kw_only=True)
class Named:
    # A name ODF gives, as written with the prefix ODF writes, which is how
    # fastexcel matches it, and by its namespace, which is how XML reads it;
    # a crafted file may bind a prefix to another namespace, so that the two
    # part
    written: str
    bound: str


def _named(*, prefix: str, namespace: str, name: str) -> Named:
    return Named(written=f"{prefix}:{name}", bound=f"{namespace}{PARTS}{name}")


SHEET = _named(prefix="table", namespace=TABLE, name="table")
NAME = _named(prefix="table", namespace=TABLE, name="name")
ROW = _named(prefix="table", namespace=TABLE, name="table-row")
CELLS = frozenset(
    _named(prefix="table", namespace=TABLE, name=name).written
    for name in ("table-cell", "covered-table-cell")
)
ROWS_REPEATED = _named(prefix="table", namespace=TABLE, name="number-rows-repeated")
COLUMNS_REPEATED = _named(
    prefix="table", namespace=TABLE, name="number-columns-repeated"
)
VALUE_TYPE = _named(prefix="office", namespace=OFFICE, name="value-type")
BOOLEAN_VALUE = _named(prefix="office", namespace=OFFICE, name="boolean-value")
ATTRIBUTES = (NAME, ROWS_REPEATED, COLUMNS_REPEATED, VALUE_TYPE, BOOLEAN_VALUE)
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
TYPES = tuple(word.encode() for word in (TIME, BOOLEAN))
QUOTES = (b'"', b"'")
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
        parser = expat.ParserCreate(namespace_separator=PARTS)
        parser.namespace_prefixes = True
        parser.StartElementHandler = walk.start
        parser.Parse(content, True)  # noqa: FBT003 - expat's own flag, that no more follows
    except NOT_XML as error:
        raise unreadable(sheet=sheet, error=error) from error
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
        if closed < 0:
            return False
        count = content[opened:closed]
        if not (count.isdigit() and int(count) > 0):
            return False
        at = content.find(REPEATED, closed)
    return True


def _written(*, name: str) -> str:
    # A name as the file writes it, with its prefix where it has one
    _, _, rest = name.partition(PARTS)
    if not rest:
        return name
    local, _, prefix = rest.partition(PARTS)
    return f"{prefix}:{local}" if prefix else local


def _bound(*, name: str) -> str:
    # A name by its namespace, where it has one
    namespace, _, rest = name.partition(PARTS)
    return f"{namespace}{PARTS}{rest.partition(PARTS)[0]}" if rest else name


@dataclass(frozen=True, kw_only=True)
class _Readings:
    # The attributes of an element that ODF names, each by its name as
    # written, as fastexcel reads it, and by its namespace, as XML does
    written: Mapping[Named, str]
    bound: Mapping[Named, str]

    def each(self) -> tuple[Mapping[Named, str], Mapping[Named, str]]:
        return self.written, self.bound


def _readings(*, attributes: dict[str, str]) -> _Readings:
    written = {_written(name=name): value for name, value in attributes.items()}
    bound = {_bound(name=name): value for name, value in attributes.items()}
    return _Readings(
        written={
            each: written[each.written]
            for each in ATTRIBUTES
            if each.written in written
        },
        bound={each: bound[each.bound] for each in ATTRIBUTES if each.bound in bound},
    )


def _whole(*, count: str) -> int | None:
    # A repeat's count, where it is a whole number from 1, as ODS allows
    digits = count.removeprefix("+")
    if digits.isascii() and digits.isdigit() and int(digits) > 0:
        return int(digits)
    return None


class _Walk:
    # The rows of the sheet read and their cells, in order, each's place
    # counted from the repeats before it, and what is found among them. Each
    # is told by its name as written, as fastexcel tells it, and what it
    # holds by either reading of its attributes. The sheet ends where another
    # starts, as fastexcel ends it, even one within a cell of it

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
        written = _written(name=name)
        if written == SHEET.written:
            readings = _readings(attributes=attributes)
            self._within = readings.written.get(NAME) == self._sheet
        elif self._within and written == ROW.written:
            self._row = self._next_row
            self._next_column = 1
            self._next_row += self._repeats(
                readings=_readings(attributes=attributes),
                key=ROWS_REPEATED,
                what="the start of a row",
                column=1,
            )
        elif self._within and self._row and written in CELLS:
            # Once a row has started, as a cell before any has no place
            self._cell(readings=_readings(attributes=attributes))

    def _cell(self, *, readings: _Readings) -> None:
        for reading in readings.each():
            kind = reading.get(VALUE_TYPE)
            written = reading.get(BOOLEAN_VALUE, "")
            if kind == TIME:
                self._find(column=self._next_column, holds=TIMED)
                break
            if kind == BOOLEAN and written not in BOOLEANS:
                self._find(
                    column=self._next_column,
                    holds=(
                        f"a boolean written {written!r}, not true or false, which"
                        " fastexcel may read as false"
                    ),
                )
                break
        self._next_column += self._repeats(
            readings=readings,
            key=COLUMNS_REPEATED,
            what="a cell",
            column=self._next_column,
        )

    def _repeats(
        self, *, readings: _Readings, key: Named, what: str, column: int
    ) -> int:
        # How many times a row or a cell is repeated, as fastexcel counts it,
        # once where not said; a count ODS does not allow, by either reading,
        # is found, and counted as once so the rest are named where they stand
        wrong = [
            written
            for reading in readings.each()
            if (written := reading.get(key)) is not None
            and _whole(count=written) is None
        ]
        if wrong:
            self._find(
                column=column,
                holds=(
                    f"{what} repeated {wrong[0]!r} times, where ODS repeats one a"
                    " whole number of times from 1, and fastexcel reads 0 times as"
                    " none"
                ),
            )
        return _whole(count=readings.written.get(key, "1")) or 1

    def _find(self, *, column: int, holds: str) -> None:
        reference = Cell(row=self._row, column=column).reference()
        self._found.append(Unread(reference=reference, holds=holds))
