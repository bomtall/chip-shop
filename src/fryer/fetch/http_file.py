from typing import TYPE_CHECKING
from urllib.parse import quote

from fryer.core.declaration import KEY_FIELD
from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Key, Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

# The one parameter this pattern reads: the media type the source serves the
# file as, so an error page served with a 200 is refused too
MEDIA_TYPE = "media_type"


def fetch(*, client: HttpClient, source: Source, key: Key, into: Path) -> Download:
    # One file per key, at the source's url with the key in it
    url = key_url(source=source, key=key)
    media_type = source.params.get(MEDIA_TYPE)
    if not isinstance(media_type, str):
        msg = f"http_file needs params.{MEDIA_TYPE}, the type the file is served as"
        raise FetchError(msg)
    return client.download(
        url=url, source=source, media_types=frozenset({media_type}), into=into
    )


def probe(*, client: HttpClient, source: Source, key: Key) -> Probed:
    # What the source says of the key's file now, without fetching it
    return client.probe(url=key_url(source=source, key=key), source=source)


def key_url(*, source: Source, key: Key) -> str:
    if source.url is None:
        msg = f"{source.fetch} needs the source's url"
        raise FetchError(msg)
    # Quoted whole, so no key can add to the path, the query or the host
    return source.url.replace(KEY_FIELD, quote(key, safe=""))
