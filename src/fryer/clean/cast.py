import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.offset import Offset, split_offsets, write_in_offset
from fryer.clean.refuse import refuse_rows
from fryer.core.declaration import TIME_DTYPES, DType

# ISO 8601, for a source that does not say how it writes times: whole seconds,
# with no offset, since one that writes fractions or a Z has to say so
ISO_DATE = "%Y-%m-%d"
ISO_DATETIME = "%Y-%m-%dT%H:%M:%S"
# As polars writes them; a source that writes flags another way needs its own
# cleaning, since map gives text
BOOLEANS = {"true": True, "false": False}
DIGITS = list("0123456789")
NON_ZERO = list("123456789")


def cast_text(*, column: str, dtype: DType, time_format: str | None) -> pl.Expr:
    # Strict throughout: text that does not read as its dtype fails the build,
    # instead of becoming a null nobody asked for
    if time_format is not None and dtype not in TIME_DTYPES:
        msg = f"{column}: a time format is for a date or datetime, not {dtype}"
        raise CleanError(msg)
    text = pl.col(column)
    match dtype:
        case DType.STR:
            # Spaces around a value are padding, never part of it: Land
            # Registry's 2009 file pads some postcodes to eight characters
            return text.str.strip_chars()
        case DType.I64:
            return text.cast(pl.Int64, strict=True)
        case DType.F64:
            return _float(column=column)
        case DType.BOOL:
            return text.replace_strict(BOOLEANS, return_dtype=pl.Boolean)
        case DType.DATE:
            return _date(
                column=column,
                time_format=ISO_DATE if time_format is None else time_format,
            )
        case DType.DATETIME:
            return _datetime(
                column=column,
                time_format=ISO_DATETIME if time_format is None else time_format,
            )
        case _:  # DType.GEOMETRY
            msg = f"{column}: a shape is read as WKB from a feature, not from text"
            raise CleanError(msg)


def _float(*, column: str) -> pl.Expr:
    # Polars reads a number too big for a float as infinity, and one too small
    # as zero, so either would be a value the source did not write. Only a
    # spelling of infinity, which has no digits, may give infinity, and only
    # text with no digit but zero before its exponent may give zero
    text = pl.col(column)
    value = text.cast(pl.Float64, strict=True)
    mantissa = text.str.to_lowercase().str.split("e").list.first()
    held = _refuse(
        column=column,
        where=value.is_infinite() & text.str.contains_any(DIGITS),
        why="is too big for a float",
        value=value,
    )
    return _refuse(
        column=column,
        where=(value == 0) & mantissa.str.contains_any(NON_ZERO),
        why="is too small for a float",
        value=held,
    )


def read_date(*, text: pl.Expr, time_format: str) -> pl.Expr:
    # Strict and exact, so text that is not wholly a date as the format writes
    # one fails the build; its write back is checked apart
    return text.str.to_date(format=time_format, strict=True, exact=True)


def write_date(*, value: pl.Expr, time_format: str) -> pl.Expr:
    # As its midnight, since polars writes no time of a date, so a format that
    # gives a time writes 00:00
    return value.cast(pl.Datetime("us")).dt.to_string(time_format)


def _date(*, column: str, time_format: str) -> pl.Expr:
    value = read_date(text=pl.col(column), time_format=time_format)
    # Written back at midnight, so a time in the text that is not midnight,
    # which a date has no room for, is refused rather than dropped
    written = write_date(value=value, time_format=time_format)
    return _as_written(
        column=column, value=value, written=written, time_format=time_format
    )


def _datetime(*, column: str, time_format: str) -> pl.Expr:
    # In UTC, as every time here is: a time with an offset is converted, and one
    # without is taken as UTC
    value = pl.col(column).str.to_datetime(
        format=time_format, time_unit="us", time_zone="UTC", strict=True, exact=True
    )
    pieces = split_offsets(column=column, time_format=time_format)
    written = (
        write_in_offset(column=column, pieces=pieces, instant=value)
        if any(isinstance(piece, Offset) for piece in pieces)
        else value.dt.to_string(time_format)
    )
    return _as_written(
        column=column, value=value, written=written, time_format=time_format
    )


def _as_written(
    *, column: str, value: pl.Expr, written: pl.Expr, time_format: str
) -> pl.Expr:
    # Polars reads times leniently: it skips spaces, takes a sign and numbers
    # without their zeros, and drops digits past microseconds. A time is taken
    # only when writing it back with its format gives the text exactly
    return _refuse(
        column=column,
        where=written != pl.col(column),
        why=f"is not written as {time_format}",
        value=value,
    )


def _refuse(*, column: str, where: pl.Expr, why: str, value: pl.Expr) -> pl.Expr:
    return refuse_rows(
        where=where,
        reason=pl.concat_str(pl.lit(f"{column}: "), pl.col(column), pl.lit(f" {why}")),
        value=value,
    )
