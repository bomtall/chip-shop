from typing import TYPE_CHECKING

from fryer.clean.table import clean_table
from fryer.clean.world_bank_pages import read_world_bank_pages

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_world_bank(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a World Bank indicator that names none: its pages of records
    # read, then cleaned as its columns declare. One module, as for a file of
    # text, so the code hash follows the reader as well as the cleaning
    return clean_table(
        table=table, raw=read_world_bank_pages(path=raw.path), key=raw.key
    )
