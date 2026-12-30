from typing import TYPE_CHECKING

from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_pages import named_files

if TYPE_CHECKING:
    from fryer.core.declaration import NewestListing


def newest_file(*, text: str, listing: NewestListing, asked: str) -> str:
    """Find the newest file of a series a WordPress site's pages link to.

    A link is the series' file when its url ends as the listing says and its
    text starts with what one of its names reads, as AmbSYS November 2018 to
    November 2026 is read by AmbSYS November 2018 to %B %Y. Of those, the one
    whose name reads the latest period is the newest, as a season's
    vaccinations link to each week's file, the newest first. Which is newest
    is not for a run to guess, so two files of the latest period, as two
    under a name of no period are, fail the listing, as do pages that link to
    no file so named: a page laid out otherwise fails loudly rather than offer
    an older file or none. The text is the answer to the url asked, which an
    answer not laid out as pages are names.
    """
    files = list(named_files(text=text, listing=listing, asked=asked))
    if not files:
        msg = (
            f"{listing.url} links to no {listing.suffix} file named as"
            f" {' or '.join(listing.names)}"
        )
        raise FetchError(msg)
    latest = max(file.day for file in files)
    newest = sorted({file.url for file in files if file.day == latest})
    if len(newest) > 1:
        msg = (
            f"{listing.url} links to more than one file that may be the newest:"
            f" {' and '.join(newest)}"
        )
        raise FetchError(msg)
    return newest[0]
