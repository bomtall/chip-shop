from typing import TYPE_CHECKING

from fryer.core.declaration import KEY_FIELD, ItemListing, PageListing
from fryer.core.period import KeyFormatError, first_day
from fryer.fetch.arcgis_items import items_offered
from fryer.fetch.errors import FetchError
from fryer.fetch.located import key_url
from fryer.fetch.read_page import page_text
from fryer.fetch.wordpress_pages import (
    children_asked,
    files_offered,
    lists_parents,
    pages_asked,
)

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import DiscoveredKeys, Key, Listing, Source
    from fryer.core.period import Step
    from fryer.fetch.client import HttpClient


def discover(
    *, client: HttpClient, source: Source, keys: DiscoveredKeys, into: Path
) -> dict[Key, str]:
    """List the keys a source offers now, each with its file's url.

    Read through the run's client, so the listing is fetched as politely as
    any file, and refused if it is not of the type declared or offers no key:
    a listing that has changed its layout fails loudly instead of offering
    nothing.
    """
    listing = keys.listing
    url = _asked(listing=listing)
    text = _read(client=client, source=source, listing=listing, url=url, into=into)
    if isinstance(listing, PageListing) and lists_parents(listing=listing):
        # The pages answered say only which to ask for next, their children
        url = children_asked(text=text, listing=listing)
        text = _read(client=client, source=source, listing=listing, url=url, into=into)
    return offered(text=text, source=source, keys=keys, asked=url)


def _read(
    *, client: HttpClient, source: Source, listing: Listing, url: str, into: Path
) -> str:
    return page_text(
        client=client,
        source=source,
        url=url,
        media_types=frozenset({listing.media_type}),
        into=into,
    )


def _asked(*, listing: Listing) -> str:
    # A listing of pages asks for as many as WordPress gives itself
    if isinstance(listing, PageListing):
        return pages_asked(listing=listing)
    return listing.url


def offered(
    *, text: str, source: Source, keys: DiscoveredKeys, asked: str
) -> dict[Key, str]:
    # What a listing's text offers, each key with its file's url; asked is the
    # url the text answers, as a listing of pages asks at more than one
    listing = keys.listing
    if isinstance(listing, ItemListing):
        found = items_offered(text=text, listing=listing, step=keys.step)
        if not found:
            msg = f"{listing.url} lists no item named as a {keys.step} release"
            raise FetchError(msg)
        return found
    if isinstance(listing, PageListing):
        found = files_offered(text=text, listing=listing, step=keys.step, asked=asked)
        if not found:
            msg = f"{listing.url} links to no file named as a {keys.step} key"
            raise FetchError(msg)
        return found
    if source.url is None:
        msg = "a listing of links finds each key in the source's url, which is missing"
        raise FetchError(msg)
    linked = keys_linked(text=text, url=source.url, step=keys.step)
    if not linked:
        msg = f"{listing.url} links to no {keys.step} key at {source.url}"
        raise FetchError(msg)
    return {key: key_url(url=source.url, key=key) for key in sorted(linked)}


def keys_linked(*, text: str, url: str, step: Step) -> frozenset[Key]:
    # Every key whose url, the source's with the key in it, the text holds.
    # Read as text, so a page of HTML and a JSON answer are read alike
    before, after = url.split(KEY_FIELD)
    found: set[Key] = set()
    start = text.find(before)
    while start >= 0:
        begins = start + len(before)
        ends = text.find(after, begins)
        if ends < 0:
            break
        candidate = text[begins:ends]
        if _is_key(step=step, text=candidate):
            found.add(candidate)
        start = text.find(before, begins)
    return frozenset(found)


def _is_key(*, step: Step, text: str) -> bool:
    try:
        first_day(step=step, key=text)
    except KeyFormatError:
        return False
    return True
