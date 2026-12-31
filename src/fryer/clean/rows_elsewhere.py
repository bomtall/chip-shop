from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.core.sheet_layout import ROWS_ELSEWHERE, parted

if TYPE_CHECKING:
    from fryer.core.declaration import Table
    from fryer.core.sheet_layout import RowsElsewhere


def rows_elsewhere(
    *, table: Table, raw: pl.LazyFrame, elsewhere: RowsElsewhere
) -> pl.LazyFrame:
    """Pass over the rows of a sheet another declaration reads, by their label.

    As a sheet whose column of figures gives counts on some rows and a rate
    on others, each row's told by a label, as BUS08b's measures are, is read
    by a declaration of each unit, so each table's figures are in one. A row
    whose cell of the declared column gives one of the labels is passed over,
    and no other: a row of a label neither declaration names, as a measure a
    release adds, is read, for the column's map of the labels its table reads
    to refuse, and one whose cell is empty is read, for the validators to
    hold back its key. Each label names a row at least, so a label declared
    wrong, or one a release drops or renames, fails the build rather than
    passing over nothing. The sheet's own rows are judged, before any is read
    as a row for each period.
    """
    headers = headers_of(
        table=table, names=[elsewhere.column], present=raw.collect_schema().names()
    )
    # A column the header lacks, which clean_table refuses, as it does any
    # declared column missing, so the rows are left for it
    if not headers:
        return raw
    given = set(raw.select(pl.concat_list(headers).explode()).collect().to_series())
    missing = [label for label in elsewhere.labels if label not in given]
    if missing:
        msg = (
            f"params.{ROWS_ELSEWHERE} names {parted(texts=missing)}, which"
            f" no row of the table gives in {elsewhere.column}: a label declared"
            " wrong, or one a release dropped or renamed"
        )
        raise CleanError(msg)
    # An empty cell gives no label, so its row is read
    labelled = pl.any_horizontal(
        pl.col(header).is_in(elsewhere.labels).fill_null(value=False)
        for header in headers
    )
    return raw.filter(~labelled)
