from typing import TYPE_CHECKING, Annotated

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import (
    LETTERS,
    PARTED_BY,
    LayoutError,
    column_letters,
    column_number,
    one_line,
    text_of,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Source
    from fryer.core.sheet_layout import Cell

# The params of a table whose header leaves a cell blank over a column it
# reads, as the ONS's workforce jobs leave their column of quarters unheaded:
# the letters of each such column, a colon, and the name it is read by, each
# column parted from the next by a semicolon, as A: quarter; and of one with a
# column blank throughout among its columns, as they leave one between their
# quarters and their figures: the letters of each, parted alike, as B. The
# header runs on past each, as past no other blank cell, so the table's
# columns beyond are read; a cell the source says is blank that holds text
# fails the build, as does a blank column that holds a value below its header
# cell, rather than either being read as the source does not say, or passed
# over unseen. Here, not with the other layout params, which every fetch of a
# file reads, as only a workbook's build reads these
UNHEADED_COLUMNS = "unheaded_columns"
UNHEADED_AFTER = ":"
BLANK_COLUMNS = "blank_columns"
# What each is, as a refusal says
UNHEADED_SAY = (
    "the letters of each column whose header cell is blank, then"
    f" {UNHEADED_AFTER} and the name it is read by, each column parted from the"
    f" next by {PARTED_BY}, as A{UNHEADED_AFTER} quarter"
)
BLANK_SAY = f"the letters of each column blank throughout, parted by {PARTED_BY}, as B"


class UnheadedColumn(FrozenModel):
    # A column of the table whose header cell is blank, by its number, the
    # first column being 1, and the name it is read by
    column: int = Field(ge=1)
    name: str = Field(min_length=1)


class HeaderBlanks(FrozenModel):
    # The blank cells a table's header runs on past: those over the columns it
    # reads by the names given, and those of the columns blank throughout, by
    # their numbers
    unheaded: tuple[UnheadedColumn, ...]
    blank_columns: tuple[Annotated[int, Field(ge=1)], ...]

    def columns(self) -> list[int]:
        # Every column whose header cell the source says is blank
        return [*(each.column for each in self.unheaded), *self.blank_columns]


# A header whose every column its own cell heads, as every one was before
NO_BLANKS = HeaderBlanks(unheaded=(), blank_columns=())


def header_blanks_of(*, source: Source, header: Cell) -> HeaderBlanks:
    # None given, none, so a source that gives neither reads its header to its
    # first blank cell, as every one did before
    blanks = HeaderBlanks(
        unheaded=_unheaded_of(source=source),
        blank_columns=_blank_columns_of(source=source),
    )
    _refuse_off_the_header(header=header, columns=blanks.columns())
    return blanks


def _unheaded_of(*, source: Source) -> tuple[UnheadedColumn, ...]:
    # Each name as one line, as a header cell is read, so it is declared as a
    # cell's would be
    text = text_of(source=source, name=UNHEADED_COLUMNS, says=UNHEADED_SAY)
    if text is None:
        return ()
    columns: list[UnheadedColumn] = []
    for part in text.split(PARTED_BY):
        letters, after, name = (each.strip() for each in part.partition(UNHEADED_AFTER))
        if not (after and _lettered(text=letters) and name):
            msg = f"params.{UNHEADED_COLUMNS} is {UNHEADED_SAY}: {part}"
            raise LayoutError(msg)
        columns.append(
            UnheadedColumn(
                column=column_number(letters=letters), name=one_line(text=name)
            )
        )
    return tuple(columns)


def _blank_columns_of(*, source: Source) -> tuple[int, ...]:
    text = text_of(source=source, name=BLANK_COLUMNS, says=BLANK_SAY)
    if text is None:
        return ()
    letters = [each.strip() for each in text.split(PARTED_BY)]
    if not all(_lettered(text=each) for each in letters):
        msg = f"params.{BLANK_COLUMNS} is {BLANK_SAY}: {text}"
        raise LayoutError(msg)
    return tuple(column_number(letters=each) for each in letters)


def _refuse_off_the_header(*, header: Cell, columns: Sequence[int]) -> None:
    # Each column whose header cell the source says is blank is given once, so
    # none is read two ways, and is one the header runs over, from its first
    # cell rightwards, so none is left unread
    repeated = sorted({column for column in columns if columns.count(column) > 1})
    left = sorted(column for column in columns if column < header.column)
    if repeated or left:
        letters = column_letters(column=(repeated or left)[0])
        why = "more than once" if repeated else f"left of {header.reference()}"
        msg = (
            f"params.{UNHEADED_COLUMNS} and params.{BLANK_COLUMNS} give column"
            f" {letters} {why}, where each gives a column the header runs over"
            " once, from its first cell rightwards"
        )
        raise LayoutError(msg)


def _lettered(*, text: str) -> bool:
    # A column's letters, as a sheet shows them, A to Z, then AA and on
    return bool(text) and all(letter in LETTERS for letter in text)
