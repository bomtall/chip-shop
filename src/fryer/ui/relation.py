from dataclasses import dataclass
from typing import TYPE_CHECKING

import duckdb
import polars as pl

from fryer.store.objects import ObjectStore

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.ids import ContentHash
    from fryer.ui.snapshot import Published

# The browser never receives a table: every page turn, sort, filter and chart
# of a large asset is a query DuckDB runs over its Parquet objects, and only
# the answer, one page of rows or an aggregate, leaves it


@dataclass(frozen=True, kw_only=True)
class Limits:
    # What one session's queries may take. marimo gives each viewer a kernel
    # of its own, so the console's memory is its viewers' sessions together
    memory_gib: int
    threads: int


# As the 4.6 spike held DuckDB, which answered every query of the full price
# paid data within it
SESSION = Limits(memory_gib=2, threads=4)


# Each row's place among the keys read, its file and its row in it, in the
# order the keys and their rows are stored, the key's by its primary key:
# a sort's ties are broken by it, as two integers sort in a fraction of the
# memory the primary key's text would. Named as no column of a table can be,
# as each is an identifier
PLACE = ("place:file", "place:row")


class QueryRefusedError(Exception):
    pass


def connected(*, limits: Limits) -> duckdb.DuckDBPyConnection:
    # In memory, with nowhere to spill, as the console writes nothing, so a
    # query over its cap is refused rather than filling a disk. In UTC, as
    # the store keeps every datetime, so a time given without a zone, and a
    # period a datetime falls in, are read alike on every host in every season
    return duckdb.connect(
        config={
            "memory_limit": f"{limits.memory_gib}GiB",
            "threads": limits.threads,
            "temp_directory": "",
            "TimeZone": "UTC",
        }
    )


def contents_of(*, published: Published) -> tuple[ContentHash, ...]:
    # Every key's content, by key, so the same keys are always the same rows
    # in the same order
    return tuple(published.keys[key] for key in sorted(published.keys))


def relation_of(
    *,
    connection: duckdb.DuckDBPyConnection,
    root: Path,
    contents: Sequence[ContentHash],
) -> duckdb.DuckDBPyRelation:
    # The keys were read as one frame by fryer.ui.snapshot.published, which
    # refuses keys of different schemas, so they read as one relation here,
    # each row with its place in them. Written as SQL, as DuckDB's relations
    # hide the reader's file and row numbers; the files named in it, not
    # bound, as a query given values is run there and then, and its answer
    # held whole, which for the full price paid data took 32 GB
    objects = ObjectStore(root=root)
    files = ", ".join(
        _literal(text=str(path))
        for content in contents
        for path in objects.files(content=content)
    )
    placed = ", ".join(
        f"{read} AS {quoted(column=column)}"
        for read, column in zip(("file_index", "file_row_number"), PLACE, strict=True)
    )
    return connection.sql(f"SELECT *, {placed} FROM read_parquet([{files}])")  # noqa: S608 - names are the code's own; each path is a quoted literal


def columns_of(*, relation: duckdb.DuckDBPyRelation) -> tuple[str, ...]:
    # The asset's own columns, without each row's place
    return tuple(column for column in relation.columns if column not in PLACE)


def _literal(*, text: str) -> str:
    escaped = text.replace("'", "''")
    return f"'{escaped}'"


def quoted(*, column: str) -> str:
    # A column named in SQL. A declared column is an identifier, so this
    # only keeps any other name from being read as SQL
    escaped = column.replace('"', '""')
    return f'"{escaped}"'


# How DuckDB names the type a DATETIME column is read as
_ZONED = "TIMESTAMP WITH TIME ZONE"


def fetched(*, relation: duckdb.DuckDBPyRelation) -> pl.DataFrame:
    # The answer, as polars reads Python's values, since DuckDB hands polars
    # a frame only through pyarrow, which is no dependency. A datetime is
    # read without its zone and given UTC back, the session's own, as DuckDB
    # hands Python one with its zone only through pytz, no dependency either
    zoned = [
        column
        for column, kind in zip(relation.columns, relation.types, strict=True)
        if str(kind) == _ZONED
    ]
    unzoned = relation.select(
        ", ".join(
            f"{quoted(column=column)}::TIMESTAMP AS {quoted(column=column)}"
            if column in zoned
            else quoted(column=column)
            for column in relation.columns
        )
    )
    try:
        rows = unzoned.fetchall()
    except duckdb.OutOfMemoryException as error:
        msg = (
            "the query needs more memory than a session is given, so it is"
            " refused: narrow the filters and ask again"
        )
        raise QueryRefusedError(msg) from error
    return pl.DataFrame(
        rows, schema=relation.columns, orient="row", infer_schema_length=None
    ).with_columns(pl.col(zoned).cast(pl.Datetime("us")).dt.replace_time_zone("UTC"))


def counted(*, relation: duckdb.DuckDBPyRelation) -> int:
    # A lazy relation counts no rows, so a page that shows a count asks
    [[rows]] = fetched(relation=relation.aggregate("count(*)")).rows()
    return rows
