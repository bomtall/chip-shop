from typing import TYPE_CHECKING

from fryer.core.sheet_layout import PARTED_BY, LayoutError, parted_of
from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

# The one parameter this pattern reads: the media type the source serves the
# file as, so an error page served with a 200 is refused too, or the types,
# parted by a semicolon, where it serves some keys' files as one and some as
# another, as NHS England serves most months of referral to treatment as XLSX
# and some as XLS: a file served as any of them is taken. Text, as a source's
# params are; a type declared names no parameters, as the type served is
# compared less its own
MEDIA_TYPE = "media_type"
SAYS = "the type the file is served as, or the types it may be served as"


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # One file per key, where the key's file is
    return client.download(
        url=located.url,
        source=source,
        media_types=media_types_of(source=source),
        into=into,
    )


def media_types_of(*, source: Source) -> frozenset[str]:
    # Before a byte is fetched, so a source that does not say what its file is
    # served as asks nothing of its host
    try:
        types = parted_of(
            source=source,
            name=MEDIA_TYPE,
            says=SAYS,
            empty="as no file is served as no type",
        )
    except LayoutError as error:
        msg = f"http_file needs params.{MEDIA_TYPE}: {error}"
        raise FetchError(msg) from error
    if types is None:
        msg = f"http_file needs params.{MEDIA_TYPE}, {SAYS}, parted by {PARTED_BY}"
        raise FetchError(msg)
    return frozenset(types)


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # What the source says of the key's file now, without fetching it
    return client.probe(url=located.url, source=source)
