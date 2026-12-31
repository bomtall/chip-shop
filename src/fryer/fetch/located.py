from typing import TYPE_CHECKING
from urllib.parse import quote

from fryer.core.declaration import (
    KEY_FIELD,
    LOCATING,
    DiscoveredKeys,
    Key,
    NewestKeys,
)
from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from fryer.core.declaration import Keys, Source


class Located(FrozenModel):
    # One key of a source and the url of its file, which a fetch fetches and a
    # probe asks after, and where the key was last fetched from, None if it
    # never was, so a pattern that finds the newest file itself can refuse one
    # older than readers have
    key: Key
    url: str
    fetched: str | None


def locate(
    *,
    source: Source,
    keys: Keys | None,
    key: Key,
    listed: str | None,
    fetched: str | None,
) -> Located:
    """Find where a key's file is.

    A source with a url has each key's file at it, with the key in it. One
    whose listing of items or pages gives each key its url, or its one key the
    newest file its pages link to, has each where the listing said: where it
    says now, if this run listed the key, else where the key was last fetched
    from, as a key kept from what readers see may no longer be listed, or not
    listed this run. Any other source needs its url. Where the key was last
    fetched from goes with it either way.
    """
    if source.url is not None:
        return Located(key=key, url=key_url(url=source.url, key=key), fetched=fetched)
    if not _listed(keys=keys):
        # A url dropped from a declaration fails, rather than the key quietly
        # going on from where the ledger says it was fetched
        msg = f"{source.fetch} needs the source's url"
        raise FetchError(msg)
    url = listed if listed is not None else fetched
    if url is None:
        msg = (
            f"{key} has no url: its source's listing did not offer it this run,"
            " and it has never been fetched"
        )
        raise FetchError(msg)
    return Located(key=key, url=url, fetched=fetched)


def _listed(*, keys: Keys | None) -> bool:
    # Whether a listing gives each key its file's url, as no key gives its place
    if isinstance(keys, NewestKeys):
        return True
    return isinstance(keys, DiscoveredKeys) and isinstance(keys.listing, LOCATING)


def key_url(*, url: str, key: Key) -> str:
    # A source's url with the key in it, quoted whole, so no key can add to the
    # path, the query or the host
    return url.replace(KEY_FIELD, quote(key, safe=""))
