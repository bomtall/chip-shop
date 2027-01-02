from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import id_headers, named_period
from fryer.core.sheet_layout import (
    BEFORE_PERIODS,
    GAP,
    VALUE,
    gaps_read,
    parted,
    reads_as,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table

# The two columns of a period's figures again and that period's, as they are
# set side by side to be compared
_AGAIN = "again"
_KEPT = "kept"


def before_periods(
    *, table: Table, raw: pl.LazyFrame, parts: Sequence[str]
) -> pl.LazyFrame:
    """Leave out the columns before a table's periods, as its source says they read.

    A table of a column a period may give before its first period, with no
    blank column between, columns that are no period, as the latest year's
    figure again, its share of the total and its changes over the years,
    which each release renames as the year moves on, so they are known by
    how each reads, as a sheet's title is: how it starts, then the text after
    each gap, a gap standing for what a release writes anew. Each header cell
    but the id columns that reads as one of the parts says is left out, and
    no other, so none of them is read as a period. They come before every
    period, so a header cell before the last of them that reads otherwise, a
    period or a column a release adds, fails the build rather than be read as
    a period; and one at least is there, so a release that renames them all,
    whose columns would be read as periods, fails too, as does one that
    leaves them all out, to be declared again. A part led by a gap names a
    period's figures again, headed by the period, as 2023 emphasised (Mt) is,
    so the period its gap stands for is one the table keeps, and its figures
    are that period's, or the build fails: a release that gives its latest
    year there alone, or other figures there, loses no period's figures
    unseen. The id columns are read wherever they are, as before.
    """
    ids = id_headers(table=table)
    headers = [name for name in raw.collect_schema().names() if name not in ids]
    before = [
        name
        for name in headers
        if any(reads_as(text=name, pattern=part) for part in parts)
    ]
    declared = parted(texts=parts)
    if not before:
        msg = (
            f"params.{BEFORE_PERIODS} says how each column before the table's"
            f" periods reads, {declared}, and no header cell reads so: a release"
            " that renamed them, whose columns would be read as periods, or left"
            " them out"
        )
        raise CleanError(msg)
    last = headers.index(before[-1])
    stray = [name for name in headers[:last] if name not in before]
    if stray:
        msg = (
            f"the table's header has {stray[0]} before {before[-1]}, the last"
            " column before its periods, and it reads as none of"
            f" params.{BEFORE_PERIODS} says a column before them does, {declared}:"
            " a period before them, or a column a release added, which would be"
            " read as a period"
        )
        raise CleanError(msg)
    kept = {named_period(text=name): name for name in headers if name not in before}
    for name in before:
        for part in parts:
            gaps = gaps_read(text=name, pattern=part) if part.startswith(GAP) else None
            if gaps is not None:
                _refuse_unrepeated(
                    table=table, raw=raw, header=name, period=gaps[0], kept=kept
                )
    return raw.drop(before)


def _refuse_unrepeated(
    *,
    table: Table,
    raw: pl.LazyFrame,
    header: str,
    period: str,
    kept: dict[str, str],
) -> None:
    # A period's figures again, by the header of a part led by a gap: the
    # period the gap stands for, less the spaces at its ends, is one the table
    # keeps, and each figure is that period's, so it is passed over as a copy
    if period.strip() not in kept:
        msg = (
            f"the table's header has {header} before its periods, a period's"
            f" figures again as params.{BEFORE_PERIODS} reads it, and its period,"
            f" {period.strip()}, is none the table keeps: a release that gives"
            " that period there alone, whose figures would be lost"
        )
        raise CleanError(msg)
    pairs = (
        raw.select(
            pl.col(header).alias(_AGAIN), pl.col(kept[period.strip()]).alias(_KEPT)
        )
        .filter(~_same(digits=table.columns[VALUE].digits))
        .collect()
    )
    if pairs.height:
        again, held = ("nothing" if cell is None else cell for cell in pairs.row(0))
        msg = (
            f"the table's header has {header} before its periods, a period's"
            f" figures again as params.{BEFORE_PERIODS} reads it, and a figure of"
            f" it is {again} where {kept[period.strip()]} gives {held}: figures"
            " that are not the period's, which would be lost"
        )
        raise CleanError(msg)


def _same(*, digits: int | None) -> pl.Expr:
    # Each pair of cells one text, or both empty, or numbers that agree to the
    # significant digits the table keeps its figures to, within one unit of
    # the last, as Excel works out each of two copies on its own, and exactly
    # where it keeps whole numbers
    again, held = pl.col(_AGAIN), pl.col(_KEPT)
    numbers = [each.cast(pl.Float64, strict=False) for each in (again, held)]
    largest = pl.max_horizontal(numbers[0].abs(), numbers[1].abs())
    unit = (
        pl.lit(0.0)
        if digits is None
        else pl.lit(10.0).pow(largest.log10().floor() - (digits - 1))
    )
    agree = (numbers[0] - numbers[1]).abs() <= unit
    return (
        (again == held).fill_null(value=False)
        | (again.is_null() & held.is_null())
        | agree.fill_null(value=False)
    )
