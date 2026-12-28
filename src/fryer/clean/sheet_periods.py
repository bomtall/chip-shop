from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import PERIOD, VALUE

if TYPE_CHECKING:
    from fryer.core.declaration import Table


def period_rows(*, table: Table, raw: pl.LazyFrame) -> pl.LazyFrame:
    """Read a table of a column per period as a row for each id and period.

    The id columns are those the table declares, but its period and value,
    each found by any of its names, wherever it is in the header; every other
    header cell names a period, as its text reads, so a release that adds a
    period adds rows, and needs no change to the declaration. A row of the
    result holds a row's id columns, the period, and the value in that
    period's cell, as text, for clean_table to cast and to make the markers
    the value declares null. A cell left empty is no value, so has no row.
    An id column missing, or renamed, fails in clean_table, as any declared
    column missing does; its header cell is read as a period until then.
    """
    ids = {
        each
        for name, names in table.read_names().items()
        if name not in {PERIOD, VALUE}
        for each in names
    }
    heading = raw.collect_schema().names()
    periods = [name for name in heading if name not in ids]
    if not periods:
        msg = (
            "the table's header has no period column: each of its cells names an"
            " id column the table declares"
        )
        raise CleanError(msg)
    return raw.unpivot(
        index=[name for name in heading if name in ids],
        on=periods,
        variable_name=PERIOD,
        value_name=VALUE,
    ).filter(pl.col(VALUE).is_not_null())
