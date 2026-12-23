from typing import TYPE_CHECKING

from fryer.core.declaration import KEY_FIELD
from fryer.core.period import KeyFormatError, first_day
from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import DiscoveredKeys, Key, Source
    from fryer.core.period import Step
    from fryer.fetch.client import HttpClient


def discover(
    *, client: HttpClient, source: Source, keys: DiscoveredKeys, into: Path
) -> frozenset[Key]:
    """List the keys a source offers now, from the page that links to them.

    Read through the run's client, so the page is fetched as politely as any
    file, and refused if it is not of the type declared or names no key: a
    page that has changed its layout fails loudly instead of offering nothing.
    """
    listing = keys.listing
    if source.url is None:
        msg = "a listing of links finds each key in the source's url, which is missing"
        raise FetchError(msg)
    download = client.download(
        url=listing.url,
        source=source,
        media_types=frozenset({listing.media_type}),
        into=into,
    )
    try:
        text = download.path.read_bytes().decode("utf-8")
    except UnicodeDecodeError as error:
        msg = f"{listing.url} is not text in UTF-8: {error}"
        raise FetchError(msg) from error
    finally:
        download.path.unlink()
    found = keys_linked(text=text, url=source.url, step=keys.step)
    if not found:
        msg = f"{listing.url} links to no {keys.step} key at {source.url}"
        raise FetchError(msg)
    return found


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
