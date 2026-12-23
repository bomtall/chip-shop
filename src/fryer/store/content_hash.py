import json
from enum import StrEnum, auto
from typing import TYPE_CHECKING

import duckdb
import polars as pl

from fryer.core.ids import ContentHash
from fryer.store.geoparquet import GeoParquetError, shape_columns

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

# Written for a null, which no value can be once backslashes are escaped
NULL = "\\N"
ESCAPES = (("\\", "\\\\"), ("\t", "\\t"), ("\n", "\\n"), ("\r", "\\r"))
# DuckDB reads a path as a pattern, so one of these would hash other files too
PATTERN = frozenset("*?[{")
LANES = 4
TWO_64 = 2**64


class Kind(StrEnum):
    # The kinds of column a table may hold, named as declarations name them
    STR = auto()
    I64 = auto()
    F64 = auto()
    BOOL = auto()
    DATE = auto()
    DATETIME = auto()
    # WKB, in longitude and latitude on WGS 84, as GeoParquet metadata says
    GEOMETRY = auto()


# Enum and Categorical are text, with a fixed or an open set of values
KINDS: Mapping[type[pl.DataType], Kind] = {
    pl.String: Kind.STR,
    pl.Enum: Kind.STR,
    pl.Categorical: Kind.STR,
    pl.Int64: Kind.I64,
    pl.Float64: Kind.F64,
    pl.Boolean: Kind.BOOL,
    pl.Date: Kind.DATE,
    pl.Datetime: Kind.DATETIME,
    pl.Binary: Kind.GEOMETRY,
}


class ContentHashError(Exception):
    pass


def parquet_hash(*, path: Path, digits: Mapping[str, int]) -> ContentHash:
    # Chosen in step 3.1 over sorting rows into one stream: each row is written
    # as text and hashed, and the hashes are added up in four 64-bit lanes. Row
    # order does not count and nothing is sorted, so it runs in parallel in
    # little memory: 10 s and 0.6 GB for the 31.8 million rows of price paid,
    # where sorting took 17 s and 24 GB. DuckDB 1.4.5 and 1.5.6 agree on both.
    # It guards against accidental change, not against rows made to collide
    if PATTERN & set(str(path)):
        msg = (
            f"{path} cannot be hashed: its name holds one of {''.join(sorted(PATTERN))}"
        )
        raise ContentHashError(msg)
    kinds = _kinds(path=path, digits=digits)
    connection = duckdb.connect()
    # A time with a zone is written in the session's zone, so fix it
    connection.execute("SET TimeZone = 'UTC'")
    # A shape is read as the bytes stored, not as DuckDB's own geometry, so
    # its hash does not hang on how DuckDB reads or writes one
    connection.execute("SET enable_geoparquet_conversion = false")
    # The names, kinds and digits count, and are written so no name can pass for
    # another: the same values under other names or kinds hash differently
    header = json.dumps(
        [[name, kind, digits.get(name)] for name, kind in kinds.items()],
        ensure_ascii=False,
    )
    row = " || chr(9) || ".join(
        _written(name=name, kind=kind, digits=digits) for name, kind in kinds.items()
    )
    lanes = ", ".join(
        f"CAST(sum(('0x' || substr(h, {1 + 16 * lane}, 16))::UBIGINT) % {TWO_64}"
        " AS VARCHAR)"
        for lane in range(LANES)
    )
    source = f"read_parquet({_literal(text=str(path))})"
    query = (
        f"WITH r AS (SELECT sha256({row}) AS h FROM {source}) "  # noqa: S608 - built from quoted names and literals
        f"SELECT sha256({_literal(text=header)} || ':' || count(*) || ':'"
        f" || concat_ws(':', {lanes})) FROM r"
    )
    with connection:
        # An aggregate always gives one row of one value
        ((digest,),) = connection.execute(query).fetchall()
    return ContentHash(digest)


def _kinds(*, path: Path, digits: Mapping[str, int]) -> dict[str, Kind]:
    # From the file as polars wrote it: DuckDB converts some types on reading,
    # such as a duration to an integer, and renames columns that differ by case
    schema = pl.read_parquet_schema(path)
    kinds = {name: _kind(dtype=dtype) for name, dtype in schema.items()}
    problems = [
        f"{name} is {schema[name]}" for name, kind in kinds.items() if kind is None
    ]
    folded = [name.casefold() for name in schema]
    problems += [
        f"{name} differs from another column only by case"
        for name in schema
        if folded.count(name.casefold()) > 1
    ]
    floats = {name for name, kind in kinds.items() if kind is Kind.F64}
    problems += [
        f"{name} is a float, so it needs its digits"
        for name in sorted(floats - set(digits))
    ]
    problems += [
        f"digits are given for {name}, which is not a float"
        for name in sorted(set(digits) - floats)
    ]
    problems += _shape_problems(path=path, schema=schema)
    if not schema:
        problems.append("it has no columns")
    if problems:
        msg = f"{path} cannot be hashed: {', '.join(problems)}"
        raise ContentHashError(msg)
    return {name: kind for name, kind in kinds.items() if kind is not None}


def _shape_problems(*, path: Path, schema: Mapping[str, pl.DataType]) -> list[str]:
    # Bytes are a shape only where the file's GeoParquet metadata says so
    try:
        shapes = shape_columns(path=path)
    except GeoParquetError as error:
        return [str(error)]
    binary = {name for name, dtype in schema.items() if dtype == pl.Binary}
    problems = [
        f"{name} is binary, which only a shape in GeoParquet may be"
        for name in sorted(binary - shapes)
    ]
    problems += [
        f"GeoParquet names {name} a shape, which is not a binary column"
        for name in sorted(shapes - binary)
    ]
    return problems


def _kind(*, dtype: pl.DataType) -> Kind | None:
    # A datetime must be in microseconds, which every other time here is
    if isinstance(dtype, pl.Datetime) and dtype.time_unit != "us":
        return None
    return KINDS.get(type(dtype))


def _written(*, name: str, kind: Kind, digits: Mapping[str, int]) -> str:
    column = '"' + name.replace('"', '""') + '"'
    match kind:
        case Kind.STR:
            text = column
            for raw, escaped in ESCAPES:
                text = (
                    f"replace({text}, {_literal(text=raw)}, {_literal(text=escaped)})"
                )
        case Kind.F64:
            # Rounded to its declared significant digits, since a sum computed in
            # parallel can differ in its last bits; every NaN and both zeros are
            # each written one way
            text = (
                f"CASE WHEN isnan({column}) THEN 'nan' WHEN {column} = 0 THEN '0'"
                f" ELSE printf('%.{digits[name] - 1}e', {column}) END"
            )
        case Kind.GEOMETRY:
            text = f"hex({column})"
        case _:
            text = f"CAST({column} AS VARCHAR)"
    return f"coalesce({text}, {_literal(text=NULL)})"


def _literal(*, text: str) -> str:
    return "'" + text.replace("'", "''") + "'"
