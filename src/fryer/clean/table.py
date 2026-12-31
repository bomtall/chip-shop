from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.cast import cast_text
from fryer.clean.codes import map_codes
from fryer.clean.error import CleanError
from fryer.clean.nulls import null_text
from fryer.clean.rename import rename_columns
from fryer.clean.repeats import number_repeats
from fryer.core.declaration import DType

if TYPE_CHECKING:
    from fryer.core.declaration import Column, Key, Table


def clean_table(*, table: Table, raw: pl.LazyFrame, key: Key) -> pl.LazyFrame:
    # The build of one key of a dataset that names none: the source's text,
    # renamed, cast and mapped as its columns declare, and its rows numbered
    # where its source repeats keys. Expressible in config, so it needs no code
    return number_repeats(table=table, rows=clean_rows(table=table, raw=raw, key=key))


def clean_rows(*, table: Table, raw: pl.LazyFrame, key: Key) -> pl.LazyFrame:
    # The source's text cleaned, its rows not yet numbered, so a build that
    # cleans a key a part at a time numbers them once its parts are together
    sources = _sources(table=table, present=raw.collect_schema().names(), key=key)
    named = rename_columns(
        frame=raw,
        names={source: name for name, source in sources.items() if source != name},
    )
    # A column the key's file does not have is null text there, cast as any
    # other is, so every key's table has one schema
    filled = named.with_columns(
        pl.lit(None, dtype=pl.String).alias(name)
        for name in table.columns
        if name not in sources
    )
    _check_columns(table=table, schema=filled.collect_schema())
    nulled = filled.with_columns(
        null_text(column=name, nulls=column.nulls)
        for name, column in table.columns.items()
        if column.nulls
    )
    # In declared order, so the table does not depend on the order of the source
    return nulled.select(
        _clean_column(name=name, column=column, key=key)
        for name, column in table.columns.items()
    )


def _sources(*, table: Table, present: list[str], key: Key) -> dict[str, str]:
    # The header each column the key's file has is read from: whichever of its
    # names the file has, else its source name, for the rename to say is
    # missing. A column declared absent from the key is refused if the file
    # has it by any of its names, as a range declared wrong would otherwise
    # null what the file holds; or by its own, which its nulls would replace,
    # unless a column the key holds reads that header and renames it away
    read = table.read_names()
    held = [name for name in read if table.columns[name].held_in(key=key)]
    claimed = {each for name in held for each in read[name]}
    unexpected = [
        each
        for name, names in read.items()
        if name not in held
        for each in dict.fromkeys((*names, name))
        if each in present and (each in names or each not in claimed)
    ]
    if unexpected:
        msg = f"the source has {', '.join(unexpected)}, declared absent from key {key}"
        raise CleanError(msg)
    sources: dict[str, str] = {}
    for name in held:
        found = [each for each in read[name] if each in present]
        if len(found) > 1:
            msg = f"the source has {name} more than once, as {', '.join(found)}"
            raise CleanError(msg)
        sources[name] = found[0] if found else read[name][0]
    return sources


def _check_columns(*, table: Table, schema: pl.Schema) -> None:
    missing = [name for name in table.columns if name not in schema]
    if missing:
        msg = f"the source has no column {', '.join(missing)}"
        raise CleanError(msg)
    # A column the source adds is refused, so it is noticed and declared, not dropped
    undeclared = [name for name in schema if name not in table.columns]
    if undeclared:
        msg = f"the source has columns that are not declared: {', '.join(undeclared)}"
        raise CleanError(msg)
    # The source's text, so a column is read one way however the source was
    # parsed; a shape alone is read as WKB, which has no text
    typed = [
        name
        for name, dtype in schema.items()
        if dtype != _read_as(column=table.columns[name])
    ]
    if typed:
        msg = (
            "cleaning reads text, and a shape as WKB, and these columns are not:"
            f" {', '.join(typed)}"
        )
        raise CleanError(msg)


def _read_as(*, column: Column) -> type[pl.DataType]:
    return pl.Binary if column.dtype == DType.GEOMETRY else pl.String


def _clean_column(*, name: str, column: Column, key: Key) -> pl.Expr:
    if column.dtype == DType.GEOMETRY:
        return pl.col(name)
    if column.map is not None:
        return map_codes(column=name, codes=column.map)
    return cast_text(
        column=name, dtype=column.dtype, time_format=column.time_format_of(key=key)
    )
