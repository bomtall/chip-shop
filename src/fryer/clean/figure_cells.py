from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.cast import DIGITS, NON_ZERO
from fryer.clean.error import CleanError
from fryer.clean.figures import figures_of, headers_of
from fryer.clean.sheet_periods import NOTE_CLOSES, NOTE_OPENS, WRITTEN
from fryer.core.frozen import FrozenModel
from fryer.core.period_marks import REVISED
from fryer.core.sheet_layout import PERIOD, VALUE

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import Table

# What parts a figure's thousands, as 5,566, three digits after each
COMMA = ","
THOUSANDS = 3
# What may stand before a figure's digits, and what parts its fraction
MINUS = "-"
POINT = "."
# A revision's mark, after its figure and one space, as 51,995 [r]
MARK = f" {REVISED.note}"


class Figure(FrozenModel):
    # A figure's cell as its column's cast is to read it, and whether the cell
    # carried the revision's mark
    text: str
    marked: bool


class Refusal(FrozenModel):
    # Why a figure's cell is not read, as its refusal says once it names it
    why: str


def figure_cells(
    *, table: Table, raw: pl.LazyFrame, commas: bool, marks: bool
) -> pl.LazyFrame:
    """Read each figure written as text as its column's cast reads a number.

    A figure is a cell of a column the table declares a number outside its
    key, found by whichever of its names the header has. Where commas is
    true, a comma may part its thousands, as 5,566, and it is read less
    them, so a comma anywhere else, as 55,66, fails the build, rather than
    give a number the source did not write. Where marks is true, the table
    is of period columns, one figure a row, and the value's cell may carry
    the revision's mark after its figure, as 51,995 [r], which is read as the
    figure, and the flag period_rows gives beside it, true where the period's
    header cell gives the mark, is made true where the cell does too, so it
    is false only where neither is marked; a cell whose square brackets are
    not that mark once, after one space, as another mark or an empty one,
    fails the build, as one with any mark does where marks is false. A text
    the column declares a null is left for clean_table to make null, marked
    or not, and any other text, as a figure with a letter in it, for its cast
    to refuse.
    """
    present = raw.collect_schema().names()
    figures = figures_of(table=table)
    columns: list[pl.Expr] = []
    for name, column in table.columns.items():
        commaed, marked = commas and name in figures, marks and name == VALUE
        if not (commaed or marked):
            continue
        for header in headers_of(table=table, names=(name,), present=present):
            columns += _read(
                raw=raw,
                header=header,
                nulls=frozenset(column.nulls),
                commas=commaed,
                marks=marked,
            )
    return raw.with_columns(columns)


def _read(
    *,
    raw: pl.LazyFrame,
    header: str,
    nulls: frozenset[str],
    commas: bool,
    marks: bool,
) -> list[pl.Expr]:
    # Each text once, in the sheet's order, so the cell of this column refused
    # is its first on the sheet; and, where it may be marked, its flag
    texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
    read = {
        text: _figure(text=text, nulls=nulls, commas=commas, marks=marks)
        for text in texts.collect().to_series()
    }
    for text, cell in read.items():
        if isinstance(cell, Refusal):
            place = _place(raw=raw, header=header, text=text)
            msg = f"column {header} has {text}{place}: {cell.why}"
            raise CleanError(msg)
    cells = {text: cell for text, cell in read.items() if isinstance(cell, Figure)}
    figures = {text: cell.text for text, cell in cells.items()}
    replaced = [_replaced(header=header, texts=figures, alias=header)]
    if not marks:
        return replaced
    # True where the cell is marked, and elsewhere as period_rows read its
    # period's header cell
    revised = {text: WRITTEN[True] for text, cell in cells.items() if cell.marked}
    flag = pl.col(header).replace_strict(
        revised, default=pl.col(REVISED.column), return_dtype=pl.String
    )
    return [*replaced, flag.alias(REVISED.column)]


def _place(*, raw: pl.LazyFrame, header: str, text: str) -> str:
    # A table of period columns, read long, gives each figure's period, by
    # which its cell is found on the sheet; any other is found by its column
    if PERIOD not in raw.collect_schema().names():
        return ""
    first = raw.filter(pl.col(header) == text).select(pl.col(PERIOD).first())
    return f" in period {first.collect().item()}"


def _replaced(*, header: str, texts: Mapping[str, str], alias: str) -> pl.Expr:
    return pl.col(header).replace_strict(texts, return_dtype=pl.String).alias(alias)


def _figure(
    *, text: str, nulls: frozenset[str], commas: bool, marks: bool
) -> Figure | Refusal:
    marked = marks and text.endswith(MARK)
    figure = text.removesuffix(MARK) if marked else text
    if figure in nulls:
        return Figure(text=figure, marked=marked)
    if NOTE_OPENS in figure or NOTE_CLOSES in figure:
        return Refusal(why=_bracketed(marks=marks))
    if not (commas and COMMA in figure):
        return Figure(text=figure, marked=marked)
    whole = _less_commas(text=figure)
    if whole is None:
        return Refusal(
            why="its commas do not each part the thousands of its figure, as"
            " 5,566's does, so it is not read as a number"
        )
    return Figure(text=whole, marked=marked)


def _bracketed(*, marks: bool) -> str:
    # A mark the table says its figures may carry, but written otherwise, or
    # one where it says they carry none
    if marks:
        return (
            f"its square brackets are not the revision's mark, {REVISED.note}, once"
            f" after its figure and a space, as 51,995 {REVISED.note} has"
        )
    return (
        "it gives a mark in square brackets, which the table does not say its"
        " figures may carry, so it is not read as a number"
    )


def _less_commas(*, text: str) -> str | None:
    # A minus, if any, then a whole number of one to three digits, not 0 where
    # a comma follows, then three after each comma, then a point and digits,
    # if any, so a comma that could part a fraction, as 0,5 or 1,50 might,
    # is refused rather than read as thousands
    whole, point, fraction = text.removeprefix(MINUS).partition(POINT)
    first, *rest = whole.split(COMMA)
    parted = (
        0 < len(first) <= THOUSANDS
        and first[0] in NON_ZERO
        and all(len(part) == THOUSANDS for part in rest)
        and all(set(part) <= set(DIGITS) for part in (first, *rest, fraction))
        and bool(fraction) == bool(point)
    )
    return text.replace(COMMA, "") if parted else None
