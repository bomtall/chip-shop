from typing import TYPE_CHECKING

from fryer.clean.feature_pages import read_feature_pages
from fryer.clean.table import clean_table

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_features(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a dataset of features that names none: its pages of GeoJSON
    # read, then cleaned as its columns declare. One module, as for a file of
    # text, so the code hash follows the reader as well as the cleaning
    return clean_table(
        table=table, raw=read_feature_pages(path=raw.path, table=table), key=raw.key
    )
