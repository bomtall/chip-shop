from string import ascii_uppercase
from typing import TYPE_CHECKING, Self

from pydantic import Field, model_validator

from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The parameters a pattern that reads a workbook's table reads: the name of
# the sheet a key's table is on, and the first cell of the table's header, as
# A6
SHEET = "sheet"
HEADER = "header"
# And whether the table's periods are columns, as a table that gains one each
# release has: every header cell but the id columns the table declares is a
# period, and the table is read as a row for each id and period, its period
# and its value in columns of these names
PERIOD_COLUMNS = "period_columns"
PERIOD = "period"
VALUE = "value"
ADDED = (PERIOD, VALUE)
# And, for a table whose totals a blank row parts from its rows, the number of
# the row its rows start in: the rows between its header and that row are its
# totals, then the blank row. Right below the header when not given
FIRST_ROW = "first_row"
# And, for a sheet named by its number, which a release may number otherwise
# under the same header, how its title reads, so a sheet holding another
# table fails: how it starts, then, after each gap, text that follows in
# order, a gap standing for what a release writes anew, as the years its
# figures cover; and for a table whose rows a line runs straight into, as a
# source line, with no blank row between, how that line starts
TITLE = "title"
GAP = "..."
FOOTER = "footer"
# And the declared column, if any, whose cells are periods written as people
# write them, each read as the period one time_format reads: less the notes in
# square brackets after it, as Aug 2026 [r], as a period's header cell is, and
# with a month's name, in capitals or in full, as JAN or June, as %b writes it
PERIOD_CELLS = "period_cells"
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


# A sheet's title is its first cell, as an accessible statistics table puts it
TITLE_CELL = Cell(row=1, column=1)


class SheetLayout(FrozenModel):
    # Where the config-driven build finds a key's table in its workbook: on the
    # sheet of this name, whose title reads so where one is given, its header
    # starting at this cell, and its rows starting in the row of this number,
    # ending before a row blank across the table, or one that starts with the
    # footer where one is given
    sheet: str = Field(min_length=1)
    title: str | None = Field(min_length=1)
    header: Cell
    first_row: int
    footer: str | None = Field(min_length=1)

    @model_validator(mode="after")
    def _rows_below_header(self) -> Self:
        # Below the header, so neither it nor what is above it is read as a row
        if self.first_row <= self.header.row:
            msg = (
                f"the first row, {self.first_row}, is not below the header in row"
                f" {self.header.row}"
            )
            raise ValueError(msg)
        return self


def layout_of(*, source: Source) -> SheetLayout:
    sheet = source.params.get(SHEET)
    header = source.params.get(HEADER)
    if not (isinstance(sheet, str) and sheet and isinstance(header, str)):
        msg = (
            f"{source.fetch} needs params.{SHEET} and params.{HEADER}: the sheet a"
            " key's table is on, and the first cell of the table's header, as A6"
        )
        raise LayoutError(msg)
    cell = cell_at(reference=header)
    return SheetLayout(
        sheet=sheet,
        title=_text_of(source=source, name=TITLE, line="the sheet's title reads"),
        header=cell,
        first_row=_first_row(source=source, header=cell),
        footer=_text_of(
            source=source,
            name=FOOTER,
            line="the line right below the table's rows starts",
        ),
    )


def _text_of(*, source: Source, name: str, line: str) -> str | None:
    # None when not given, so a source that does not give it reads its table as
    # every one did before
    text = source.params.get(name)
    if text is not None and not (isinstance(text, str) and text):
        msg = f"params.{name} is text: how {line}"
        raise LayoutError(msg)
    return text


def _first_row(*, source: Source, header: Cell) -> int:
    # Right below the header when not given, so a source that does not give it
    # reads its table as every one did before
    if FIRST_ROW not in source.params:
        return header.row + 1
    first = source.params[FIRST_ROW]
    # Past the blank row below the header at least, so a row is passed over;
    # true is no number, though Python takes it for 1
    if isinstance(first, bool) or not isinstance(first, int) or first < header.row + 2:
        msg = (
            f"params.{FIRST_ROW} is the number of the row the table's rows start"
            " in, below its totals and the blank row that parts them from its"
            f" rows: a whole number, from {header.row + 2} for a header in row"
            f" {header.row}"
        )
        raise LayoutError(msg)
    return first


def period_columns_of(*, source: Source) -> bool:
    # False when not given, so a source that does not give it reads its table
    # as it is laid out, as every one did before
    periods = source.params.get(PERIOD_COLUMNS, False)
    if not isinstance(periods, bool):
        msg = (
            f"params.{PERIOD_COLUMNS} is true or false: whether each header cell"
            " but the id columns the table declares is a period"
        )
        raise LayoutError(msg)
    return periods


def period_cells_of(*, source: Source) -> str | None:
    # None when not given, so every cell is read as it is written, as before
    column = source.params.get(PERIOD_CELLS)
    if column is not None and not (isinstance(column, str) and column):
        msg = (
            f"params.{PERIOD_CELLS} is text: the name of the column the table declares"
        )
        raise LayoutError(msg)
    return column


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
