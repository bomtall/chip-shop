from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.clean.sheet_periods import WRITTEN
from fryer.core.capped_figures import CAP_MARK, CAPPED_FIGURES, capped_flag

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table


@dataclass(frozen=True, kw_only=True)
class _Read:
    # A header's figures, each past its cap read as its number, and whether
    # each is capped
    figures: pl.Expr
    capped: pl.Expr


def capped_figures(
    *, table: Table, raw: pl.LazyFrame, columns: Sequence[str]
) -> pl.LazyFrame:
    """Read each figure written past its cap, as 104+, as its number, the cap kept.

    Each column named is one the table declares a number, found by whichever
    of its names the sheet has. A cell that ends with the cap's mark, +, is
    read less it, for the column's cast to read the number before it, and the
    flag the reader adds beside the column, named by its name and _capped, is
    true; every other cell, or none, is read as written, its flag false, so
    a sheet that writes no cap builds the flag all false, and the flag is
    there on every build, a key whose file lacks the column among them. A
    cell of the mark alone, or of it twice, as 104++, fails the build, naming
    its column and its text, so no text is read as a number the source did
    not write; one the column declares a null is left for clean_table to make
    null. Each distinct text is read once, in the sheet's order, as
    fryer.clean.figure_cells reads a figure.
    """
    present = raw.collect_schema().names()
    held = [
        capped_flag(column=name)
        for name in columns
        if capped_flag(column=name) in present
    ]
    if held:
        msg = (
            f"the sheet has a column {held[0]}, where params.{CAPPED_FIGURES} adds"
            " one of that name, which would be read in its place"
        )
        raise CleanError(msg)
    expressions: list[pl.Expr] = []
    for name in columns:
        nulls = frozenset(table.columns[name].nulls)
        read = [
            _read(raw=raw, header=header, nulls=nulls)
            for header in headers_of(table=table, names=(name,), present=present)
        ]
        capped = pl.any_horizontal(pl.lit(value=False), *(each.capped for each in read))
        flag = (
            pl.when(capped)
            .then(pl.lit(WRITTEN[True]))
            .otherwise(pl.lit(WRITTEN[False]))
        )
        expressions += [
            *(each.figures for each in read),
            flag.alias(capped_flag(column=name)),
        ]
    return raw.with_columns(expressions)


def _read(*, raw: pl.LazyFrame, header: str, nulls: frozenset[str]) -> _Read:
    texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
    capped = [
        text
        for text in texts.collect().to_series()
        if text.endswith(CAP_MARK) and text not in nulls
    ]
    for text in capped:
        number = text.removesuffix(CAP_MARK)
        if not number or number.endswith(CAP_MARK):
            msg = (
                f"column {header} has {text}, which is no number then the cap's"
                f" mark, {CAP_MARK}, once, as 104{CAP_MARK} is, so it is not read"
                " as a figure"
            )
            raise CleanError(msg)
    column = pl.col(header)
    return _Read(
        figures=column.replace(
            {text: text.removesuffix(CAP_MARK) for text in capped}
        ).alias(header),
        capped=column.is_in(pl.Series(capped, dtype=pl.String)).fill_null(value=False),
    )
