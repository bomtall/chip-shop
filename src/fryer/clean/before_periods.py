from typing import TYPE_CHECKING

from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import id_headers
from fryer.core.sheet_layout import BEFORE_PERIODS, parted, reads_as

if TYPE_CHECKING:
    from collections.abc import Sequence

    import polars as pl

    from fryer.core.declaration import Table


def before_periods(
    *, table: Table, raw: pl.LazyFrame, parts: Sequence[str]
) -> pl.LazyFrame:
    """Leave out the columns before a table's periods, as its source says they read.

    A table of a column a period may give before its first period, with no
    blank column between, columns that are no period, as the latest year's
    figure again, its share of the total and its changes over the years,
    which each release renames as the year moves on, so they are known by
    how each reads, as a sheet's title is: how it starts, then the text after
    each gap, a gap standing for what a release writes anew, as the year that
    heads the first. Each header cell but the id columns that reads as one of
    the parts says is left out, and no other, so none of them is read as a
    period, and no period is passed over unseen. They come before every
    period, so a header cell before the last of them that reads otherwise, a
    period or a column a release adds, fails the build rather than be read as
    a period; and one at least is there, so a release that renames them all,
    whose columns would be read as periods, fails too, as does one that
    leaves them all out, to be declared again. The id columns are read
    wherever they are, as before.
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
    return raw.drop(before)
