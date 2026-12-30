from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.written import empty_is_null
from fryer.clean.zipped import build_zipped_by
from fryer.core.written_header import starts_with_header, written_header
from fryer.core.zip_members import positional_names

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Key, Table


def build_unquoted_header(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a zip whose members' header row leaves labels holding
    # commas unquoted, so it reads as CSV as more columns than its rows have:
    # each member's first line is checked as written against the declared
    # names, and its rows read by position as them, then copied out, cleaned
    # and sliced as any zip's members are. One module, so the code hash
    # follows this reader as well as the zip's
    return build_zipped_by(table=table, raw=raw, reader=_read)


def _read(*, table: Table, key: Key, name: str, path: Path) -> pl.LazyFrame:
    names = positional_names(table=table, key=key)
    # Before a row is read, so a header written otherwise, as one quoting its
    # labels or naming its columns in another order would be, is refused
    # rather than its fields read under the wrong names
    with path.open("rb") as file:
        if not starts_with_header(stream=file, header=written_header(names=names)):
            msg = (
                f"{name} starts with another header than its declared columns'"
                " source names joined by commas, as written, so its fields"
                " cannot be told apart by position"
            )
            raise CleanError(msg)
    raw = pl.scan_csv(
        path,
        has_header=False,
        # The header, as checked, a line of text that no quote spans
        skip_lines=1,
        schema=dict.fromkeys(names, pl.String),
        # Padded, as later rows are, so a short first row is read as they are.
        # A short row is padded with nulls, so a file cut off mid-row is the
        # raw validators' to catch, as they judge every download before it is
        # built; a row with more fields than are named fails the build
        missing_columns="insert",
        # A path is a file, never a pattern that could read other files too
        glob=False,
    )
    # Every field read as text, for clean_table to cast; the source leaves an
    # empty field unquoted, so an empty one is a null
    return raw.select(empty_is_null(name=column) for column in names)
