from typing import TYPE_CHECKING
from urllib.parse import quote

from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Key, Source
    from fryer.fetch.client import HttpClient
    from fryer.store.fetch_record import Download

# Where a key goes in the source's url, as in pp-{key}.csv
KEY = "{key}"
# The one parameter this pattern reads: the media type the source serves the
# file as, so an error page served with a 200 is refused too
MEDIA_TYPE = "media_type"


def fetch(*, client: HttpClient, source: Source, key: Key, into: Path) -> Download:
    # One file per key, at the source's url with the key in it
    if source.url is None:
        msg = "http_file needs the source's url"
        raise FetchError(msg)
    media_type = source.params.get(MEDIA_TYPE)
    if not isinstance(media_type, str):
        msg = f"http_file needs params.{MEDIA_TYPE}, the type the file is served as"
        raise FetchError(msg)
    # Quoted whole, so no key can add to the path, the query or the host
    url = source.url.replace(KEY, quote(key, safe=""))
    return client.download(url=url, source=source, media_type=media_type, into=into)
