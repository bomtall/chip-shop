from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.headed import scan_headed_csv
from fryer.clean.headerless import scan_headerless_csv
from fryer.clean.table import clean_table
from fryer.core.publications import (
    FROM_KEY,
    KEY_PERIOD,
    KEY_REVISED_ON,
    PublicationError,
    file_fields,
    publication_of,
)

if TYPE_CHECKING:
    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table


def build_publications(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a file that is one publication of a period, which names
    # none: read as http_file's is, by its header row or by position, with
    # what its key says of it, its period's first day and the day it was
    # revised, under the names the reader adds, then cleaned as the columns
    # declare. One module, as for a file of rows, so the code hash follows the
    # reader, the key's reading and the cleaning
    try:
        publication = publication_of(key=raw.key)
    except PublicationError as error:
        raise CleanError(str(error)) from error
    read = _scanned(table=table, raw=raw)
    revised_on = publication.revised_on
    said = {
        KEY_PERIOD: publication.first_day.isoformat(),
        KEY_REVISED_ON: None if revised_on is None else revised_on.isoformat(),
    }
    declared = table.source_names_in(key=raw.key).values()
    added = read.with_columns(
        pl.lit(text, dtype=pl.String).alias(name)
        for name, text in said.items()
        if name in declared
    )
    return clean_table(table=table, raw=added, key=raw.key)


def _scanned(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    if not table.header_row:
        return scan_headerless_csv(
            path=raw.path, names=file_fields(table=table, key=raw.key)
        )
    headed = scan_headed_csv(
        path=raw.path, quotes_empty_fields=table.quotes_empty_fields
    )
    clashing = [each for each in FROM_KEY if each in headed.collect_schema().names()]
    if clashing:
        msg = f"the file has a column {', '.join(clashing)}, a name the reader adds"
        raise CleanError(msg)
    return headed
