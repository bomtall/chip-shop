from typing import TYPE_CHECKING

from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import id_headers
from fryer.core.sheet_layout import AFTER_PERIODS, STARTS_PARTED_BY

if TYPE_CHECKING:
    from collections.abc import Sequence

    import polars as pl

    from fryer.core.declaration import Table


def after_periods(
    *, table: Table, raw: pl.LazyFrame, starts: Sequence[str]
) -> pl.LazyFrame:
    """Leave out the columns after a table's periods, as its source says they start.

    A table of a column a period may follow its last period, with no blank
    column between, by columns that are no period, as the year ending in the
    latest quarter or the change in the latest year, which each release
    renames as the year moves on, so they are known by how each starts. Each
    header cell but the id columns that starts as one of the starts does is
    left out, and no other, so none of them is read as a period, and no
    period is passed over unseen. They follow every period, so a header cell
    after the first of them that starts otherwise, a period or a column a
    release adds, fails the build rather than be read as a period; and one at
    least is there, so a release that renames them all, whose columns would be
    read as periods, fails too, as does one that leaves them all out, to be
    declared again. The id columns are read wherever they are, as before.
    """
    ids = id_headers(table=table)
    headers = [name for name in raw.collect_schema().names() if name not in ids]
    after = [name for name in headers if name.startswith(tuple(starts))]
    declared = f"{STARTS_PARTED_BY} ".join(starts)
    if not after:
        msg = (
            f"params.{AFTER_PERIODS} says how each column after the table's"
            f" periods starts, {declared}, and no header cell starts so: a release"
            " that renamed them, whose columns would be read as periods, or left"
            " them out"
        )
        raise CleanError(msg)
    first = headers.index(after[0])
    stray = [name for name in headers[first:] if name not in after]
    if stray:
        msg = (
            f"the table's header has {stray[0]} after {after[0]}, the first column"
            f" after its periods, and it starts as none of params.{AFTER_PERIODS}"
            f" says a column after them does, {declared}: a period after them, or"
            " a column a release added, which would be read as a period"
        )
        raise CleanError(msg)
    return raw.drop(after)
