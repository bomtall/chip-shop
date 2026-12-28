from string import ascii_uppercase
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The parameters a pattern that reads a workbook's table reads: the name of
# the sheet a key's table is on, and the first cell of the table's header, as
# A6
SHEET = "sheet"
HEADER = "header"
# A cell is named as a sheet shows it: its column's letters, A to Z, then AA,
# AB and on, then its row's number, counting from 1
LETTERS = ascii_uppercase


class LayoutError(Exception):
    pass


class Cell(FrozenModel):
    # A cell by its place on a sheet, the first row's first column being 1, 1
    row: int = Field(ge=1)
    column: int = Field(ge=1)

    def reference(self) -> str:
        return f"{column_letters(column=self.column)}{self.row}"


class SheetLayout(FrozenModel):
    # Where the config-driven build finds a key's table in its workbook: on the
    # sheet of this name, its header starting at this cell
    sheet: str = Field(min_length=1)
    header: Cell


def layout_of(*, source: Source) -> SheetLayout:
    sheet = source.params.get(SHEET)
    header = source.params.get(HEADER)
    if not (isinstance(sheet, str) and sheet and isinstance(header, str)):
        msg = (
            f"{source.fetch} needs params.{SHEET} and params.{HEADER}: the sheet a"
            " key's table is on, and the first cell of the table's header, as A6"
        )
        raise LayoutError(msg)
    return SheetLayout(sheet=sheet, header=cell_at(reference=header))


def cell_at(*, reference: str) -> Cell:
    # Written as a sheet shows it, so a cell has one name: upper case letters,
    # then a row's number with no zero before it
    row = reference.lstrip(LETTERS)
    letters = reference.removesuffix(row)
    if not (letters and row.isascii() and row.isdigit() and not row.startswith("0")):
        msg = (
            f"{reference!r} is not a cell: its column's letters, then its row's"
            " number, as A6"
        )
        raise LayoutError(msg)
    return Cell(row=int(row), column=column_number(letters=letters))


def column_number(*, letters: str) -> int:
    number = 0
    for letter in letters:
        number = number * len(LETTERS) + LETTERS.index(letter) + 1
    return number


def column_letters(*, column: int) -> str:
    letters = ""
    left = column
    while left:
        left, place = divmod(left - 1, len(LETTERS))
        letters = LETTERS[place] + letters
    return letters
