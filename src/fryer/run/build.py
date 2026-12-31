import shutil
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.clean.raw_key import RawKey
from fryer.core.fetch_pattern import FetchPattern
from fryer.run.patterns import PATTERNS

if TYPE_CHECKING:
    from collections.abc import Generator

    import polars as pl

    from fryer.core.declaration import Key, Source, Table
    from fryer.core.ids import ContentHash
    from fryer.store.disk import DiskStore


def build_key(  # noqa: PLR0913 - each says what is built, and from what
    *,
    store: DiskStore,
    into: DiskStore,
    source: Source,
    table: Table,
    key: Key,
    raw: ContentHash,
    work: Path,
) -> ContentHash:
    # Built from the bytes as kept in store, never from a download, so what
    # was built can be built again from the store alone, and kept in into,
    # which fryer verify keeps apart. The reader takes a file, so the bytes
    # are copied out to one for as long as the build reads them
    copy = work / raw
    with store.open_raw(content=raw) as stream, copy.open("wb") as writing:
        shutil.copyfileobj(stream, writing)
    try:
        with configured(
            source=source, table=table, key=key, raw=copy, work=work
        ) as frame:
            return into.put_table(
                table=frame,
                primary_key=table.built_key(),
                digits=digits_of(table=table),
            )
    finally:
        copy.unlink()


@contextmanager
def configured(
    *, source: Source, table: Table, key: Key, raw: Path, work: Path
) -> Generator[pl.LazyFrame]:
    # The config-driven build of one key, read as its source's fetch pattern
    # reads. What the reader copies out of the raw file is kept in work until
    # the frame has been collected, and removed after. The runner refuses a
    # pattern it has not got before anything is fetched
    build = PATTERNS[FetchPattern(source.fetch)].build
    with tempfile.TemporaryDirectory(dir=work) as folder:
        yield build(
            table=table,
            raw=RawKey(path=raw, source=source, key=key, into=Path(folder)),
        )


def digits_of(*, table: Table) -> dict[str, int]:
    # The significant digits each float column is hashed to
    return {
        name: column.digits
        for name, column in table.columns.items()
        if column.digits is not None
    }
