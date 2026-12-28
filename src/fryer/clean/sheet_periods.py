from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import PERIOD, VALUE

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table

ADDED = (PERIOD, VALUE)


def period_rows(*, table: Table, raw: pl.LazyFrame) -> pl.LazyFrame:
    """Read a table of a column per period as a row for each id and period.

    The id columns are those the table declares, but its period and value,
    each found by any of its names, wherever it is in the header; every other
    header cell names a period, as its text reads, so a release that adds a
    period adds rows, and needs no change to the declaration. A row of the
    result holds a row's id columns, the period, and the value in that
    period's cell, as text, for clean_table to cast and to make the markers
    the value declares null. A cell left empty is no value, so has no row,
    and a table with no value in any period's cell, which would have no row
    at all, fails, as a header with no rows does. An id column missing, or
    renamed, fails in clean_table, as any declared column missing does; its
    header cell is read as a period until then.
    """
    ids = frozenset(
        each
        for name, names in table.read_names().items()
        if name not in ADDED
        for each in names
    )
    heading = raw.collect_schema().names()
    periods = _periods(heading=heading, ids=ids)
    _refuse_no_value(raw=raw, periods=periods)
    return raw.unpivot(
        index=[name for name in heading if name in ids],
        on=periods,
        variable_name=PERIOD,
        value_name=VALUE,
    ).filter(pl.col(VALUE).is_not_null())


def _periods(*, heading: Sequence[str], ids: frozenset[str]) -> list[str]:
    periods = [name for name in heading if name not in ids]
    if not periods:
        msg = (
            "the table's header has no period column: each of its cells names an"
            " id column the table declares"
        )
        raise CleanError(msg)
    # A table already long, with a column of each, is no table of periods
    clashing = [name for name in periods if name in ADDED]
    if clashing:
        msg = (
            f"the table's header has a period {', '.join(clashing)}, a name the"
            " reader gives a column it adds"
        )
        raise CleanError(msg)
    return periods


def _refuse_no_value(*, raw: pl.LazyFrame, periods: Sequence[str]) -> None:
    # Judged whole before it is turned long, as its rows are already in
    # memory, read so by 16.0's reader
    held = (
        raw.select(
            pl.any_horizontal(pl.col(name).is_not_null().any() for name in periods)
        )
        .collect()
        .item()
    )
    if not held:
        msg = "the table has no rows: every one of its period cells is empty"
        raise CleanError(msg)
