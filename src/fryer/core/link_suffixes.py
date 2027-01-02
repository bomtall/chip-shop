from typing import TYPE_CHECKING

from fryer.core.declaration import ListedKeys, WordPressListing
from fryer.core.sheet_layout import PARTED_BY

if TYPE_CHECKING:
    from fryer.core.declaration import Keys

# How the url of a file a WordPress listing reads ends, as .csv, or the ends
# it may have, parted by a semicolon, as .xlsx; .xls, where a source publishes
# some keys' files in one format and some in another, as NHS England
# publishes most months of referral to treatment as XLSX workbooks and some
# as XLS: a link is read whichever of them its url ends with. Each less the
# spaces at its ends, so those beside a semicolon are no part of it. Text,
# not a list, as fryer.core.declaration types it, which every build reaches,
# and read here, which no build reaches
WHERE = "keys.listing.suffix"


def suffixes_of(*, listing: WordPressListing) -> tuple[str, ...]:
    return tuple(part.strip() for part in listing.suffix.split(PARTED_BY))


def suffix_problems(*, keys: Keys | None) -> list[str]:
    # Every url ends with the empty text, so a suffix with an empty part would
    # read every link its names read, whatever its file, and is refused as it
    # loads rather than when the listing runs; a derived asset has no keys
    if not isinstance(keys, ListedKeys):
        return []
    listing = keys.listing
    if not isinstance(listing, WordPressListing) or all(suffixes_of(listing=listing)):
        return []
    msg = (
        f"{WHERE}: {listing.suffix} is how a file's url ends, or the ends it may"
        f" have, parted by {PARTED_BY}, and none of them empty, as every url"
        " ends with the empty text"
    )
    return [msg]
