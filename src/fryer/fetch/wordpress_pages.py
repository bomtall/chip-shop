import json
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

from fryer.core.declaration import PER_PAGE_FIELD
from fryer.core.period import first_day, key_of, period_on
from fryer.fetch.errors import FetchError
from fryer.fetch.html_links import links_in
from fryer.fetch.released import released_on

if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import date

    from fryer.core.declaration import Key, PageListing, WordPressListing
    from fryer.core.period import Step

# The most pages the WordPress REST API answers with at once, which the listing
# asks for, so an answer of as many may have left some out
MOST_PAGES = 100
# How the REST API is asked for the pages under others, by their ids, and for
# only some fields of each page: a page's id, or what the listing reads of it,
# its link and its content, whose html is rendered
PARENT_FIELD = "parent"
FIELDS_FIELD = "_fields"
ID_FIELD = "id"
LINK_FIELD = "link"
CONTENT_FIELD = "content"
RENDERED_FIELD = "rendered"
READ_FIELDS = f"{LINK_FIELD},{CONTENT_FIELD}"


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


def pages_asked(*, listing: WordPressListing) -> str:
    # Every page at once, as many as WordPress gives, which the declared url
    # leaves out, so the most is said here alone
    return _asked(url=listing.url, fields={PER_PAGE_FIELD: MOST_PAGES})


def lists_parents(*, listing: PageListing) -> bool:
    # A url that asks for each page's id alone gives no html to read links
    # in, so it names the pages under which are those that link to the files
    query = parse_qs(urlsplit(listing.url).query, keep_blank_values=True)
    return query.get(FIELDS_FIELD) == [ID_FIELD]


def children_asked(*, text: str, listing: PageListing) -> str:
    """Ask for the children of every page a listing of parents answered with.

    The REST API answers for the pages under any of a list of parents, so a
    listing whose files are two levels below the page its url names, as a
    work area's year pages each have a page a quarter under them, takes two
    requests however many pages there are: the second asks as the declared
    url does, but for the pages under those the first gave, each with its
    link and the html of its content, and as many as WordPress gives at once.
    """
    ids = sorted(
        {
            _id(item=item, url=listing.url)
            for item in _answer(text=text, url=listing.url)
        }
    )
    if not ids:
        msg = f"{listing.url} answered with no pages, so none has children to ask for"
        raise FetchError(msg)
    parents = ",".join(str(each) for each in ids)
    children = {
        PARENT_FIELD: parents,
        FIELDS_FIELD: READ_FIELDS,
        PER_PAGE_FIELD: MOST_PAGES,
    }
    return _asked(url=listing.url, fields=children)


def _asked(*, url: str, fields: dict[str, str | int]) -> str:
    # The url with these fields in place of any it gives of the same names,
    # its lists of ids and of fields written with commas, as WordPress reads
    parts = urlsplit(url)
    kept = [
        (name, value)
        for name, value in parse_qsl(parts.query, keep_blank_values=True)
        if name not in fields
    ]
    query = urlencode([*kept, *fields.items()], safe=",")
    return urlunsplit(parts._replace(query=query))


def files_offered(
    *, text: str, listing: PageListing, step: Step, asked: str
) -> dict[Key, str]:
    """Read the files a WordPress site's pages link to, each with its key.

    A link is a key's file when its url ends as the listing says and its text
    starts with a period one of its names reads, as Monthly A&E November 2026
    (CSV, 28KB) is November 2026's, and VTE risk assessment 2026-27: Quarter 2
    (CSV, 133KB) is the quarter from July 2026, of a financial year. Any other
    link, such as one to the same month's spreadsheet or to a commentary, is
    passed over, as is a file older than the listing's start. Every key from
    the start to the newest linked must be there, so a file whose link is
    named otherwise, or that is gone, fails the listing rather than quietly
    offering one key fewer. The text is the answer to the url asked, which an
    answer not laid out as pages are names, as a listing of parents asks for
    their children at a url of its own.
    """
    start = period_on(step=step, day=first_day(step=step, key=listing.start))
    found: dict[int, str] = {}
    for file in _linked(
        text=text, listing=listing, step=step, start=start, asked=asked
    ):
        _refuse_doubles(found=found, file=file, listing=listing, step=step)
        found[file.period] = file.url
    _refuse_gaps(found=found, start=start, listing=listing, step=step)
    return {key_of(step=step, period=period): found[period] for period in sorted(found)}


def _linked(
    *, text: str, listing: PageListing, step: Step, start: int, asked: str
) -> Iterator[_File]:
    for file in named_files(text=text, listing=listing, asked=asked):
        if (period := period_on(step=step, day=file.day)) >= start:
            yield _File(period=period, url=file.url)


def named_files(
    *, text: str, listing: WordPressListing, asked: str
) -> Iterator[NamedFile]:
    # Every file the pages link to whose url ends as the listing says and
    # whose link's text starts with what one of its names reads; asked is the
    # url the text answers, which a refusal names
    for page in _pages(text=text, url=asked):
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
    return [_page(item=item, url=url) for item in _answer(text=text, url=url)]


def _answer(*, text: str, url: str) -> list[object]:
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
    return parsed


def _page(*, item: object, url: str) -> _Page:
    # A page without its link and the html of its content is not laid out as
    # the listing reads it, so it fails rather than offer nothing
    link = item.get(LINK_FIELD) if isinstance(item, dict) else None
    content = item.get(CONTENT_FIELD) if isinstance(item, dict) else None
    html = content.get(RENDERED_FIELD) if isinstance(content, dict) else None
    if not (isinstance(link, str) and isinstance(html, str)):
        msg = f"{url} answered with a page without its link and the html of its content"
        raise FetchError(msg)
    return _Page(link=link, html=html)


def _id(*, item: object, url: str) -> int:
    # A page's id, a whole number, as its children are asked for by it; a
    # flag is not one, though Python counts it as a number
    page_id = item.get(ID_FIELD) if isinstance(item, dict) else None
    if not isinstance(page_id, int) or isinstance(page_id, bool):
        msg = (
            f"{url} answered with a page without its id, by which its children"
            " are asked for"
        )
        raise FetchError(msg)
    return page_id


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
