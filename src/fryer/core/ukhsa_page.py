from dataclasses import dataclass
from urllib.parse import parse_qs, urlsplit

from pydantic import Field, ValidationError

from fryer.core.frozen import FrozenModel

# What a page of the UKHSA data dashboard's API is, as Django REST Framework's
# page-number pagination writes one: how many records the series holds, a link
# to the page either side, and the page's records. Kept out of the fetch and the
# build so both judge a page alike: the fetch as it keeps each page, and the
# build as it reads the pages kept

# The query parameter a link names its page by. A link to the first page names
# none, as the API leaves it out
PAGE = "page"
FIRST = 1


class PageError(Exception):
    pass


class Links(FrozenModel):
    # Every member of a page but its records, as the API names them, so a page
    # that says more is refused, not half read
    count: int = Field(ge=0, strict=True)
    next: str | None = Field(strict=True)
    previous: str | None = Field(strict=True)


@dataclass(frozen=True, kw_only=True)
class Page:
    links: Links
    records: list[object]


def read_page(*, parsed: object) -> Page:
    # parsed is a page's JSON as read, or None where it was not JSON
    match parsed:
        case {"results": list() as records, **said}:
            try:
                links = Links.model_validate(said)
            except ValidationError as error:
                msg = f"does not say what page it is as the UKHSA's API does: {error}"
                raise PageError(msg) from error
            return Page(links=links, records=records)
        case _:
            msg = (
                "is not a page of the UKHSA's API: an object of how many records"
                " there are, links to the pages either side, and its records"
            )
            raise PageError(msg)


def check_links(*, links: Links, number: int, pages: int) -> None:
    # Page number of pages links to the page after it unless it is the last, and
    # to the page before it unless it is the first, so a page other than the one
    # asked for, or pages missing, repeated or out of order, are refused
    _check_link(
        name="next",
        link=links.next,
        due=number + 1 if number < pages else None,
        number=number,
        pages=pages,
    )
    _check_link(
        name="previous",
        link=links.previous,
        due=number - 1 if number > FIRST else None,
        number=number,
        pages=pages,
    )


def _check_link(
    *, name: str, link: str | None, due: int | None, number: int, pages: int
) -> None:
    found = None if link is None else _linked(link=link, name=name)
    if found != due:
        shown = "no page" if found is None else f"page {found}"
        msg = (
            f"links to {shown} as its {name} page, where it is page {number} of {pages}"
        )
        raise PageError(msg)


def _linked(*, link: str, name: str) -> int:
    # Only the page a link names is read: the API's cache keeps a page as it was
    # first asked for, so the rest of a link's query is not always the one asked
    try:
        query = urlsplit(link).query
    except ValueError as error:
        # A link the API sent can be malformed, and that is a refusal like any
        # other, not an end to the run
        msg = f"links to {link} as its {name} page, which is not a url"
        raise PageError(msg) from error
    named = parse_qs(query).get(PAGE)
    if named is None:
        return FIRST
    match named:
        case [number] if number.isascii() and number.isdigit():
            return int(number)
        case _:
            msg = f"links to {link} as its {name} page, which names no one page"
            raise PageError(msg)
