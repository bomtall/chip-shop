from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.store.fetch_record import Download


@dataclass(frozen=True, kw_only=True)
class Read:
    # One request's download and its bytes, read and let go of: a page asked
    # for to be read, as a listing or the page that says where a file is, is
    # not kept
    download: Download
    body: bytes


def read_page(
    *,
    client: HttpClient,
    source: Source,
    url: str,
    media_types: frozenset[str],
    into: Path,
) -> Read:
    download = client.download(
        url=url, source=source, media_types=media_types, into=into
    )
    try:
        body = download.path.read_bytes()
    finally:
        download.path.unlink()
    return Read(download=download, body=body)


def page_text(
    *,
    client: HttpClient,
    source: Source,
    url: str,
    media_types: frozenset[str],
    into: Path,
) -> str:
    # A page of text, as HTML or a listing is, in UTF-8 or refused
    body = read_page(
        client=client, source=source, url=url, media_types=media_types, into=into
    ).body
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError as error:
        msg = f"{url} is not text in UTF-8: {error}"
        raise FetchError(msg) from error
