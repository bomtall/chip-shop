from enum import StrEnum

import polars as pl

from fryer.clean.error import CleanError

# Chrono's %Z reads a time without its offset by skipping a word, which is how a
# time is read as its source wrote it
SKIP_WORD = "%Z"
ZONE_NAME = "Z"
# Chrono's ISO 8601 code, which holds a %:z that would be missed inside it
ISO_WITH_OFFSET = "+"
MINUTES_IN_HOUR = 60


class Offset(StrEnum):
    # The offsets polars both reads and writes; it reads %::z and %:::z only
    # leniently, and cannot write %#z
    HOURS_MINUTES = "%z"
    HOURS_COLON_MINUTES = "%:z"


def split_offsets(*, column: str, time_format: str) -> list[str | Offset]:
    # The format in pieces, each offset apart from the strftime codes around it.
    # A code is a % and what follows it, so the z of %%z, a percent sign and a
    # z, is not an offset
    pieces: list[str | Offset] = []
    named = False
    start = at = 0
    while at < len(time_format):
        if time_format[at] != "%":
            at += 1
            continue
        end = at + 1
        while time_format[end : end + 1] in {":", "#"}:
            end += 1
        letter = time_format[end : end + 1]
        if letter == ISO_WITH_OFFSET:
            msg = f"{column}: %+ has an offset, so write it out, with %z or %:z"
            raise CleanError(msg)
        named = named or letter == ZONE_NAME
        if letter != "z":
            at = end + 1
            continue
        offset = _offset(
            column=column, code=time_format[at : end + 1], after=time_format[end + 1 :]
        )
        pieces.extend([time_format[start:at], offset])
        start = at = end + 1
    pieces.append(time_format[start:])
    # The time is written back as the source wrote it, which has no zone, so
    # polars cannot write a zone's name beside an offset
    if named and any(isinstance(piece, Offset) for piece in pieces):
        msg = f"{column}: a time with an offset cannot also have a zone name, %Z"
        raise CleanError(msg)
    return [piece for piece in pieces if piece]


def _offset(*, column: str, code: str, after: str) -> Offset:
    if code not in set(Offset):
        msg = f"{column}: an offset is written as %z or %:z, not {code}"
        raise CleanError(msg)
    # %Z skips the whole word, so text joined to the offset would be skipped too
    if after and not after[0].isspace():
        msg = f"{column}: an offset must end the time or be followed by white space"
        raise CleanError(msg)
    return Offset(code)


def write_in_offset(
    *, column: str, pieces: list[str | Offset], instant: pl.Expr
) -> pl.Expr:
    # Polars keeps no offset once it has read a time as an instant. So the text
    # is read again with its offsets skipped, giving the time as the source
    # wrote it, and the offset is how far that is from the instant. The time is
    # written back from both, so text that is right in its own offset is taken
    wall = pl.col(column).str.to_datetime(
        format="".join(
            SKIP_WORD if isinstance(piece, Offset) else piece for piece in pieces
        ),
        time_unit="us",
        strict=True,
        exact=True,
    )
    minutes = (wall - instant.dt.replace_time_zone(None)).dt.total_minutes()
    return pl.concat_str(
        _write_offset(minutes=minutes, offset=piece)
        if isinstance(piece, Offset)
        else wall.dt.to_string(piece)
        for piece in pieces
    )


def _write_offset(*, minutes: pl.Expr, offset: Offset) -> pl.Expr:
    # As chrono writes one: a sign, which is + for zero, then hours and minutes
    sign = pl.when(minutes < 0).then(pl.lit("-")).otherwise(pl.lit("+"))
    hours = (minutes.abs() // MINUTES_IN_HOUR).cast(pl.String).str.zfill(2)
    rest = (minutes.abs() % MINUTES_IN_HOUR).cast(pl.String).str.zfill(2)
    colon = ":" if offset == Offset.HOURS_COLON_MINUTES else ""
    return pl.concat_str(sign, hours, pl.lit(colon), rest)
