import os
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.core.clock import UtcDatetime
from fryer.core.frozen import FrozenModel
from fryer.store.ledger_export import FetchRow

if TYPE_CHECKING:
    from fryer.core.ids import RunId
    from fryer.store.interface import KeyRef, Store


class Download(FrozenModel):
    # What a fetch knows of a file it has downloaded, before the file is stored
    path: Path
    # As asked for, so it is the same between runs whatever the source does
    url: str
    # Where the bytes came from, after any redirect; url where there was none
    final_url: str
    fetched_at: UtcDatetime
    # None where the source sends none
    etag: str | None
    last_modified: UtcDatetime | None


def record_fetch(
    *,
    store: Store,
    run: RunId,
    ref: KeyRef,
    download: Download,
    code_hash: str,
) -> FetchRow:
    # Stores the bytes and says where they came from; the ledger keeps the record
    content = store.put_raw(source=download.path)
    with store.open_raw(content=content) as stream:
        # Measured as stored, not as the source is now, which may have changed
        size = stream.seek(0, os.SEEK_END)
    return FetchRow(
        run=run,
        asset=ref.asset,
        key=ref.key,
        url=download.url,
        final_url=download.final_url,
        fetched_at=download.fetched_at,
        etag=download.etag,
        last_modified=download.last_modified,
        content_hash=content,
        bytes=size,
        code_hash=code_hash,
    )
