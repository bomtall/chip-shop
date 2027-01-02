import zipfile
from typing import TYPE_CHECKING, Protocol

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.headed import scan_headed_csv
from fryer.clean.headerless import scan_headerless_csv
from fryer.clean.repeats import number_repeats
from fryer.clean.table import clean_rows
from fryer.core.sunk import sunk
from fryer.core.zip_members import (
    ADDED,
    MEMBER,
    ROW,
    UNREADABLE,
    member_chunks,
    members_of,
    named_members,
    positional_names,
)

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Key, Table
    from fryer.core.zip_members import Members

# The most rows of a member cleaned at once. Polars maps codes by a function of
# a whole column, which its streaming engine cannot run a batch at a time, so
# it holds every column of a frame until it has all of the one mapped: 24.6 GB
# for the 18.8 million rows of BIS's international debt securities. So a
# member is read as text into a file of its own, and cleaned from it a slice at
# a time, each slice written apart
CLEANED_AT_ONCE = 1_000_000


class MemberReader(Protocol):
    # How a member copied out of the zip is read: as text, a field a column,
    # each named by its source name, before a row is cleaned
    def __call__(
        self, *, table: Table, key: Key, name: str, path: Path
    ) -> pl.LazyFrame: ...


def build_zipped(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a zip that names none: each member is read by its header
    # row, or by position where it has none. One module, so the code hash of
    # such a dataset follows the readers as well as the cleaning
    return build_zipped_by(table=table, raw=raw, reader=scan_member)


def build_zipped_by(*, table: Table, raw: RawKey, reader: MemberReader) -> pl.LazyFrame:
    # Each member read by the reader given and cleaned, then the rows
    # numbered where the source repeats keys, so every zip's build numbers
    # them once, whatever reads its members
    return number_repeats(
        table=table, rows=zipped_rows(table=table, raw=raw, reader=reader)
    )


def zipped_rows(*, table: Table, raw: RawKey, reader: MemberReader) -> pl.LazyFrame:
    # Each member the source names for the key is copied out into raw's
    # folder, read by the reader given, and cleaned as the columns declare, a
    # slice at a time, the members in name order and each member's rows in
    # its own, so a key's rows are numbered only once all of them are
    # together. Numbered, they are held in memory at once, as a window gives
    # no row until it has read every row, which the slices otherwise avoid,
    # so a large zip that repeats keys needs room for its whole table. What
    # is cleaned is written there too, and read when the frame is collected,
    # so the folder is kept until then
    copies = _copied(
        members=members_of(source=raw.source, key=raw.key), raw=raw.path, into=raw.into
    )
    cleaned = [
        part
        for name, path in copies.items()
        for part in _member(
            table=table, key=raw.key, name=name, path=path, reader=reader
        )
    ]
    return pl.scan_parquet(cleaned, glob=False)


def _copied(*, members: Members, raw: Path, into: Path) -> dict[str, Path]:
    copies: dict[str, Path] = {}
    try:
        with zipfile.ZipFile(raw) as archive:
            for number, info in enumerate(
                named_members(archive=archive, members=members)
            ):
                # Named by its place, never by its name in the zip, so no
                # member can be written outside the folder
                path = into / f"{number}.csv"
                with path.open("wb") as file:
                    file.writelines(member_chunks(archive=archive, info=info))
                copies[info.filename] = path
    except UNREADABLE as error:
        msg = f"the zip does not read: {error}"
        raise CleanError(msg) from error
    return copies


def _member(
    *, table: Table, key: Key, name: str, path: Path, reader: MemberReader
) -> list[Path]:
    added = [each for each in ADDED if each in table.source_names_in(key=key).values()]
    read = reader(table=table, key=key, name=name, path=path)
    fields = read.collect_schema().names()
    read = read.with_row_index(name=ROW, offset=1)
    read = read.with_columns(
        pl.lit(name).alias(MEMBER), pl.col(ROW).cast(pl.String)
    ).select(*fields, *added)
    # Planned on the member itself first, so a column missing or not declared
    # is refused before a row is read
    _cleaned(table=table, key=key, name=name, raw=read)
    text = path.with_suffix(".parquet")
    sunk(frame=read, path=text)
    return _sliced(table=table, key=key, name=name, text=text)


def _sliced(*, table: Table, key: Key, name: str, text: Path) -> list[Path]:
    # Each slice cleaned is written beside the text, named by where it starts,
    # and there is one at least, so a member with no rows still gives its columns
    rows = pl.scan_parquet(text, glob=False)
    count = rows.select(pl.len()).collect().item()
    parts: list[Path] = []
    for offset in range(0, max(count, 1), CLEANED_AT_ONCE):
        part = text.with_name(f"{text.stem}-{offset}.parquet")
        sliced = rows.slice(offset, CLEANED_AT_ONCE)
        sunk(frame=_cleaned(table=table, key=key, name=name, raw=sliced), path=part)
        parts.append(part)
    return parts


def _cleaned(*, table: Table, key: Key, name: str, raw: pl.LazyFrame) -> pl.LazyFrame:
    try:
        return clean_rows(table=table, raw=raw, key=key)
    except CleanError as error:
        msg = f"{name}: {error}"
        raise CleanError(msg) from error


def scan_member(*, table: Table, key: Key, name: str, path: Path) -> pl.LazyFrame:
    if not table.header_row:
        # Some sources give a zip's columns once, in a member of their own,
        # and none in the members of data, so they are declared instead
        return scan_headerless_csv(
            path=path, names=positional_names(table=table, key=key)
        )
    headed = scan_headed_csv(path=path, quotes_empty_fields=table.quotes_empty_fields)
    clashing = [each for each in ADDED if each in headed.collect_schema().names()]
    if clashing:
        msg = f"{name} has a column {', '.join(clashing)}, a name the reader adds"
        raise CleanError(msg)
    return headed
