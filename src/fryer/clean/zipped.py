import zipfile
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.headed import scan_headed_csv
from fryer.clean.headerless import scan_headerless_csv
from fryer.clean.table import clean_table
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


def build_zipped(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a zip that names none: each member the source names for the
    # key is copied out into raw's folder, read by its header row, or by
    # position where it has none, and cleaned as the columns declare. The
    # copies are read when the frame is collected, so the folder is kept until
    # then. One module, so the code hash of such a dataset follows the readers
    # as well as the cleaning
    copies = _copied(
        members=members_of(source=raw.source, key=raw.key), raw=raw.path, into=raw.into
    )
    added = [
        name for name in ADDED if name in table.source_names_in(key=raw.key).values()
    ]
    return pl.concat(
        [
            _member(table=table, key=raw.key, name=name, path=path, added=added)
            for name, path in copies.items()
        ],
        how="vertical",
    )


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
    *, table: Table, key: Key, name: str, path: Path, added: list[str]
) -> pl.LazyFrame:
    read = _scanned(table=table, key=key, name=name, path=path)
    fields = read.collect_schema().names()
    read = read.with_row_index(name=ROW, offset=1)
    read = read.with_columns(
        pl.lit(name).alias(MEMBER), pl.col(ROW).cast(pl.String)
    ).select(*fields, *added)
    try:
        return clean_table(table=table, raw=read, key=key)
    except CleanError as error:
        msg = f"{name}: {error}"
        raise CleanError(msg) from error


def _scanned(*, table: Table, key: Key, name: str, path: Path) -> pl.LazyFrame:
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
