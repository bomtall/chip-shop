import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from fryer.core.ids import RunId
from fryer.store.fetch_record import Download, record_fetch
from fryer.store.interface import KeyRef
from fryer.store.memory import MemoryStore

if TYPE_CHECKING:
    from pathlib import Path

DATA = b"a,b\n1,2\n"
RAW_SALES = KeyRef(asset="raw.example.sales", key="2024")
FETCHED_AT = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)
CODE_HASH = "c" * 64


def _download(*, path: Path) -> Download:
    return Download(
        path=path,
        url="https://example.com/sales-2024.csv",
        final_url="https://files.example.com/sales-2024.csv",
        fetched_at=FETCHED_AT,
        etag='"abc"',
        last_modified=datetime(2026, 10, 30, 9, 0, tzinfo=UTC),
    )


def test_a_fetch_is_stored_and_recorded(tmp_path: Path) -> None:
    store = MemoryStore()
    source = tmp_path / "download"
    source.write_bytes(DATA)
    download = _download(path=source)

    record = record_fetch(
        store=store,
        run=RunId("run-1"),
        ref=RAW_SALES,
        download=download,
        code_hash=CODE_HASH,
    )

    assert record.content_hash == hashlib.sha256(DATA).hexdigest()
    assert record.bytes == len(DATA)
    assert (record.asset, record.key) == (RAW_SALES.asset, RAW_SALES.key)
    assert (record.url, record.final_url) == (download.url, download.final_url)
    assert record.etag == download.etag
    assert (record.fetched_at, record.last_modified) == (
        download.fetched_at,
        download.last_modified,
    )
    assert (record.run, record.code_hash) == ("run-1", CODE_HASH)
    with store.open_raw(content=record.content_hash) as stream:
        assert stream.read() == DATA


def test_a_download_time_must_be_utc(tmp_path: Path) -> None:
    with pytest.raises(ValidationError) as raised:
        Download(
            path=tmp_path / "download",
            url="https://example.com/sales-2024.csv",
            final_url="https://example.com/sales-2024.csv",
            fetched_at=datetime(2026, 11, 1, 2, 0),  # noqa: DTZ001 - a time without a zone, to be refused
            etag=None,
            last_modified=None,
        )

    assert "Input should have timezone info" in str(raised.value)
