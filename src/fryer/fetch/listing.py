from typing import TYPE_CHECKING

from fryer.core.declaration import (
    KEY_FIELD,
    ItemListing,
    NewestKeys,
    PageListing,
    WordPressListing,
)
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.keys import ALL_KEY
from fryer.core.passed_revisions import revisions_passed_over_of
from fryer.core.period import KeyFormatError, first_day
from fryer.core.revision_dating import revision_dating_of
from fryer.core.wordpress_fields import lists_parents
from fryer.fetch.arcgis_items import items_offered
from fryer.fetch.errors import FetchError
from fryer.fetch.located import key_url
from fryer.fetch.read_page import page_text
from fryer.fetch.wordpress_newest import newest_file
from fryer.fetch.wordpress_pages import children_asked, files_offered, pages_asked
from fryer.fetch.wordpress_publications import Revisions, publications_offered

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import (
        Key,
        ListedKeys,
        Listing,
        NewestListing,
        Source,
    )
    from fryer.core.period import Step
    from fryer.fetch.client import HttpClient


def discover(
    *, client: HttpClient, source: Source, keys: ListedKeys, into: Path
) -> dict[Key, str]:
    """List the keys a source offers now, each with its file's url.

    A source whose one key holds a whole series offers that key, at its
    newest file. Read through the run's client, so the listing is fetched as
    politely as any file, and refused if it is not of the type declared or
    offers no key: a listing that has changed its layout fails loudly instead
    of offering nothing.
    """
    listing = keys.listing
    media_type = listing.media_type
    url = _asked(listing=listing)
    text = _read(
        client=client, source=source, media_type=media_type, url=url, into=into
    )
    if isinstance(listing, PageListing) and lists_parents(listing=listing):
        # The pages answered say only which to ask for next, their children
        url = children_asked(text=text, listing=listing)
        text = _read(
            client=client, source=source, media_type=media_type, url=url, into=into
        )
    return offered(text=text, source=source, keys=keys, asked=url)


def _read(
    *, client: HttpClient, source: Source, media_type: str, url: str, into: Path
) -> str:
    # Refused if not of the type the listing declares
    return page_text(
        client=client,
        source=source,
        url=url,
        media_types=frozenset({media_type}),
        into=into,
    )


def _asked(*, listing: Listing | NewestListing) -> str:
    # A listing of pages asks for as many as WordPress gives itself
    if isinstance(listing, WordPressListing):
        return pages_asked(listing=listing)
    return listing.url


def offered(
    *, text: str, source: Source, keys: ListedKeys, asked: str
) -> dict[Key, str]:
    # What a listing's text offers, each key with its file's url; asked is the
    # url the text answers, as a listing of pages asks at more than one
    if isinstance(keys, NewestKeys):
        return {ALL_KEY: newest_file(text=text, listing=keys.listing, asked=asked)}
    listing = keys.listing
    if isinstance(listing, ItemListing):
        found = items_offered(text=text, listing=listing, step=keys.step)
        if not found:
            msg = f"{listing.url} lists no item named as a {keys.step} release"
            raise FetchError(msg)
        return found
    if isinstance(listing, PageListing):
        # A source whose pattern keys each publication of a period has every
        # file of one listed, not one alone, each revision dated as it says,
        # but for those it passes over
        if source.fetch == FetchPattern.HTTP_PUBLICATIONS:
            found = publications_offered(
                text=text,
                listing=listing,
                step=keys.step,
                asked=asked,
                revisions=Revisions(
                    dated_by=revision_dating_of(source=source),
                    passed_over=revisions_passed_over_of(source=source),
                ),
            )
        else:
            found = files_offered(
                text=text, listing=listing, step=keys.step, asked=asked
            )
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
