import json
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlencode, urljoin, urlsplit, urlunsplit

from fryer.core.declaration import PER_PAGE_FIELD
from fryer.core.period import first_day, key_of, period_on
from fryer.fetch.errors import FetchError
from fryer.fetch.html_links import links_in
from fryer.fetch.released import released_on

if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import date

    from fryer.core.declaration import Key, NewestListing, PageListing
    from fryer.core.period import Step

# The most pages the WordPress REST API answers with at once, which the listing
# asks for, so an answer of as many may have left some out
MOST_PAGES = 100


@dataclass(frozen=True, kw_only=True)
class _Page:
    # Where a page is, against which its relative links are read, and the
    # html of its content
    link: str
    html: str


@dataclass(frozen=True, kw_only=True)
class _File:
    # A file a link goes to, and the period its text names
    period: int
    url: str


@dataclass(frozen=True, kw_only=True)
class NamedFile:
    # A file a link goes to, and the day its text names: the first of its
    # period, or one day alike for every link of a name of no period
    day: date
    url: str


def pages_asked(*, listing: PageListing | NewestListing) -> str:
    # Every page at once, as many as WordPress gives, which the declared url
    # leaves out, so the most is said here alone
    parts = urlsplit(listing.url)
    asked = urlencode({PER_PAGE_FIELD: MOST_PAGES})
    query = f"{parts.query}&{asked}" if parts.query else asked
    return urlunsplit(parts._replace(query=query))


def files_offered(*, text: str, listing: PageListing, step: Step) -> dict[Key, str]:
    """Read the files a WordPress site's pages link to, each with its key.

    A link is a key's file when its url ends as the listing says and its text
    starts with a period one of its names reads, as Monthly A&E November 2026
    (CSV, 28KB) is November 2026's. Any other link, such as one to the same
    month's spreadsheet or to a commentary, is passed over, as is a file older
    than the listing's start. Every key from the start to the newest linked
    must be there, so a file whose link is named otherwise, or that is gone,
    fails the listing rather than quietly offering one key fewer.
    """
    start = period_on(step=step, day=first_day(step=step, key=listing.start))
    found: dict[int, str] = {}
    for file in _linked(text=text, listing=listing, step=step, start=start):
        _refuse_doubles(found=found, file=file, listing=listing, step=step)
        found[file.period] = file.url
    _refuse_gaps(found=found, start=start, listing=listing, step=step)
    return {key_of(step=step, period=period): found[period] for period in sorted(found)}


def _linked(
    *, text: str, listing: PageListing, step: Step, start: int
) -> Iterator[_File]:
    for file in named_files(text=text, listing=listing):
        if (period := period_on(step=step, day=file.day)) >= start:
            yield _File(period=period, url=file.url)


def named_files(
    *, text: str, listing: PageListing | NewestListing
) -> Iterator[NamedFile]:
    # Every file the pages link to whose url ends as the listing says and
    # whose link's text starts with what one of its names reads
    for page in _pages(text=text, url=listing.url):
        for link in links_in(html=page.html):
            url = urljoin(page.link, link.href)
            if not urlsplit(url).path.endswith(listing.suffix):
                continue
            day = _named(text=link.text, names=listing.names)
            if day is not None:
                yield NamedFile(day=day, url=url)


def _refuse_doubles(
    *, found: dict[int, str], file: _File, listing: PageListing, step: Step
) -> None:
    # Which file is a key's, or which key a file is, is not for a run to guess,
    # as when a page names one month's file as another's, or a link copied for
    # a new month has its text changed and not where it goes
    if found.get(file.period, file.url) != file.url:
        msg = (
            f"{listing.url} links to more than one file for"
            f" {key_of(step=step, period=file.period)}: {found[file.period]} and"
            f" {file.url}"
        )
        raise FetchError(msg)
    keys = sorted(
        key_of(step=step, period=period)
        for period, url in {**found, file.period: file.url}.items()
        if url == file.url
    )
    if len(keys) > 1:
        msg = (
            f"{listing.url} links to one file for more than one key,"
            f" {' and '.join(keys)}: {file.url}"
        )
        raise FetchError(msg)


def _pages(*, text: str, url: str) -> list[_Page]:
    try:
        parsed = json.loads(text)
    except ValueError as error:
        msg = f"{url} answered with what is not JSON: {error}"
        raise FetchError(msg) from error
    if not isinstance(parsed, list):
        msg = f"{url} answered with no list of pages"
        raise FetchError(msg)
    if len(parsed) >= MOST_PAGES:
        msg = (
            f"{url} answered with {len(parsed)} pages, as many as WordPress gives"
            " at once, so some may be left out"
        )
        raise FetchError(msg)
    return [_page(item=item, url=url) for item in parsed]


def _page(*, item: object, url: str) -> _Page:
    # A page without its link and the html of its content is not laid out as
    # the listing reads it, so it fails rather than offer nothing
    link = item.get("link") if isinstance(item, dict) else None
    content = item.get("content") if isinstance(item, dict) else None
    html = content.get("rendered") if isinstance(content, dict) else None
    if not (isinstance(link, str) and isinstance(html, str)):
        msg = f"{url} answered with a page without its link and the html of its content"
        raise FetchError(msg)
    return _Page(link=link, html=html)


def _named(*, text: str, names: tuple[str, ...]) -> date | None:
    # strptime reads a text whole, and a link's text goes on past its period,
    # with the file's type and size, so the longest start of it that a name
    # reads is taken
    for end in range(len(text), 0, -1):
        day = released_on(name=text[:end], names=names)
        if day is not None:
            return day
    return None


def _refuse_gaps(
    *, found: dict[int, str], start: int, listing: PageListing, step: Step
) -> None:
    if not found:
        return
    newest = max(found)
    missing = [
        key_of(step=step, period=period)
        for period in range(start, newest + 1)
        if period not in found
    ]
    if missing:
        msg = (
            f"{listing.url} links to no file for {', '.join(missing)}, of the"
            f" {step} keys from its start, {listing.start}, to the newest it"
            f" links to, {key_of(step=step, period=newest)}: a file named"
            " otherwise than its names, or one gone"
        )
        raise FetchError(msg)
