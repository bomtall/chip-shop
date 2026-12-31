from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

if TYPE_CHECKING:
    from fryer.core.declaration import PageListing

# How the REST API is asked for only some fields of each page: a page's id, or
# what a listing reads of it, its link, its content, whose html is rendered,
# and when it was published, in UTC, which dates a revision where a source
# republishes a period. Here, not with the listing, so a declaration whose
# listing would not ask for what its pattern needs is refused as it loads
FIELDS_FIELD = "_fields"
ID_FIELD = "id"
LINK_FIELD = "link"
CONTENT_FIELD = "content"
PUBLISHED_FIELD = "date_gmt"
# What a listing of parents asks for of each of their children
READ_FIELDS = (LINK_FIELD, CONTENT_FIELD, PUBLISHED_FIELD)


def lists_parents(*, listing: PageListing) -> bool:
    # A url that asks for each page's id alone gives no html to read links
    # in, so it names the pages under which are those that link to the files
    return _asked(listing=listing) == (ID_FIELD,)


def asks_when_published(*, listing: PageListing) -> bool:
    # Whether each page that links to a file is asked for when it was
    # published: a listing of parents asks so of their children, and any
    # other where its url asks for every field, or for that one
    asked = READ_FIELDS if lists_parents(listing=listing) else _asked(listing=listing)
    return asked is None or PUBLISHED_FIELD in asked


def _asked(*, listing: PageListing) -> tuple[str, ...] | None:
    # The fields the url asks for, written with commas, as WordPress reads
    # them; None where it names none, so is answered with every field
    query = parse_qs(urlsplit(listing.url).query, keep_blank_values=True)
    if FIELDS_FIELD not in query:
        return None
    return tuple(field for each in query[FIELDS_FIELD] for field in each.split(","))
