from typing import TYPE_CHECKING

from fryer.core.zip_members import MembersError, members_of
from fryer.fetch.errors import FetchError
from fryer.fetch.http_file import key_url

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Key, Source
    from fryer.fetch.client import HttpClient
    from fryer.store.fetch_record import Download

# The types a zip is served as. One bucket serves its zips as more than one,
# by when each was put there, so no one type can be declared. An error page,
# served as a page, is still refused, and the raw validators judge the rest
ZIP_TYPES = frozenset(
    {
        "application/zip",
        "application/x-zip-compressed",
        "application/octet-stream",
        "binary/octet-stream",
    }
)


def fetch(*, client: HttpClient, source: Source, key: Key, into: Path) -> Download:
    # One zip per key, at the source's url with the key in it, kept whole as
    # served; the build reads the members the source names from it
    url = key_url(source=source, key=key)
    try:
        # Before a byte is fetched, so a source that names no members does not
        # download a zip that nothing could read
        members_of(source=source, key=key)
    except MembersError as error:
        raise FetchError(str(error)) from error
    return client.download(url=url, source=source, media_types=ZIP_TYPES, into=into)
