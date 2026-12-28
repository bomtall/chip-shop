import json
from typing import TYPE_CHECKING
from urllib.parse import quote

from fryer.core.declaration import ITEM_FIELD
from fryer.core.period import first_day, key_of, period_on
from fryer.fetch.errors import FetchError
from fryer.fetch.released import released_on

if TYPE_CHECKING:
    from fryer.core.declaration import ItemListing, Key
    from fryer.core.period import Step


def items_offered(*, text: str, listing: ItemListing, step: Step) -> dict[Key, str]:
    """Read the releases an ArcGIS search lists, each with its file's url.

    An item is a release when its file is named as the listing says, as
    ONSPD_NOV_2026.zip is November 2026's, and its key is the release's
    period. Any other item, such as a user guide, is passed over, as is a
    release older than the listing's start.
    """
    oldest = first_day(step=step, key=listing.start)
    found: dict[Key, str] = {}
    for item in _results(text=text, url=listing.url):
        name, item_id = item.get("name"), item.get("id")
        if not (isinstance(name, str) and isinstance(item_id, str) and item_id):
            continue
        released = released_on(name=name, names=listing.names)
        if released is None or released < oldest:
            continue
        key = key_of(step=step, period=period_on(step=step, day=released))
        # Quoted whole, so no id can add to the path, the query or the host
        url = listing.file_url.replace(ITEM_FIELD, quote(item_id, safe=""))
        if found.get(key, url) != url:
            msg = f"{listing.url} lists more than one item for {key}, such as {name}"
            raise FetchError(msg)
        found[key] = url
    return found


def _results(*, text: str, url: str) -> list[dict[str, object]]:
    try:
        parsed = json.loads(text)
    except ValueError as error:
        msg = f"{url} answered with what is not JSON: {error}"
        raise FetchError(msg) from error
    # ArcGIS reports a bad query with a 200 and an error in the body
    if isinstance(parsed, dict) and "error" in parsed:
        msg = f"{url} answered with an error: {parsed['error']}"
        raise FetchError(msg)
    results = parsed.get("results") if isinstance(parsed, dict) else None
    if not isinstance(results, list):
        msg = f"{url} answered with no list of results"
        raise FetchError(msg)
    return [item for item in results if isinstance(item, dict)]
