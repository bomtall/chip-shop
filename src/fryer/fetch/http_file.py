from typing import TYPE_CHECKING

from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

# The one parameter this pattern reads: the media type the source serves the
# file as, so an error page served with a 200 is refused too
MEDIA_TYPE = "media_type"


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # One file per key, where the key's file is
    media_type = source.params.get(MEDIA_TYPE)
    if not isinstance(media_type, str):
        msg = f"http_file needs params.{MEDIA_TYPE}, the type the file is served as"
        raise FetchError(msg)
    return client.download(
        url=located.url, source=source, media_types=frozenset({media_type}), into=into
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # What the source says of the key's file now, without fetching it
    return client.probe(url=located.url, source=source)
