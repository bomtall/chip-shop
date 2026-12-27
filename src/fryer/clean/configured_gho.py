from typing import TYPE_CHECKING

from fryer.clean.gho_answers import read_gho_answers
from fryer.clean.table import clean_table

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_gho(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a GHO indicator that names none: its answer's records read,
    # then cleaned as its columns declare. One module, as for a file of text,
    # so the code hash follows the reader as well as the cleaning
    return clean_table(table=table, raw=read_gho_answers(path=raw.path), key=raw.key)
