import shutil
from typing import TYPE_CHECKING

from fryer.clean.configured import build_configured

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Table
    from fryer.core.ids import ContentHash
    from fryer.store.disk import DiskStore


def build_key(
    *, store: DiskStore, table: Table, raw: ContentHash, work: Path
) -> ContentHash:
    # Built from the bytes as kept, never from a download, so what was built
    # can be built again from the store alone. The reader takes a file, so the
    # bytes are copied out to one for as long as the build reads them
    copy = work / raw
    with store.open_raw(content=raw) as stream, copy.open("wb") as writing:
        shutil.copyfileobj(stream, writing)
    try:
        return store.put_table(
            table=build_configured(table=table, raw=copy),
            primary_key=table.primary_key,
            digits=digits_of(table=table),
        )
    finally:
        copy.unlink()


def digits_of(*, table: Table) -> dict[str, int]:
    # The significant digits each float column is hashed to
    return {
        name: column.digits
        for name, column in table.columns.items()
        if column.digits is not None
    }
