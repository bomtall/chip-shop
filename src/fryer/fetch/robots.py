from datetime import timedelta
from typing import TYPE_CHECKING
from urllib.robotparser import RobotFileParser

import httpx

from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from collections.abc import Iterable

# The name a robots.txt addresses this fetcher by, and the start of its user agent
AGENT = "chip-shop-fryer"
# Names the project and what it does, and nothing about who runs it or where
USER_AGENT = f"{AGENT} (scheduled fetches of public UK datasets)"
PATH = "/robots.txt"
# Rules as a robots.txt would write them, so one parser decides every case
NOTHING = ("User-agent: *", "Disallow: /")
EVERYTHING: tuple[str, ...] = ()
# As much as RFC 9309 asks a crawler to read. A robots.txt is held whole in
# memory, unlike a download, so what a host sends past it is never read
LARGEST = 500 * 2**10


class Robots:
    # What one origin's robots.txt allows this fetcher

    def __init__(self, *, status: int, text: str) -> None:
        self._parser = RobotFileParser()
        # The parser reads a crawl delay or request rate with int(), which
        # refuses one of more digits than Python converts. Such a delay is
        # longer than any run waits, so it is refused as a long one is
        try:
            self._parser.parse(_rules(status=status, text=text))
        except ValueError as error:
            msg = "robots.txt asks for a delay too long to read as a number"
            raise FetchError(msg) from error

    def allows(self, *, url: str) -> bool:
        return self._parser.can_fetch(AGENT, url)

    def interval(self, *, at_least: timedelta, at_most: timedelta) -> timedelta:
        # A crawl delay can only slow requests down, never speed them up. One
        # longer than a run would wait is given up on, as a long Retry-After is,
        # and compared as a whole number, as the parser reads one, before it
        # becomes a float or a timedelta, either of which a huge one overflows
        delay = self._parser.crawl_delay(AGENT)
        if delay is None:
            return at_least
        seconds = int(delay)
        if seconds > at_most.total_seconds():
            msg = (
                f"robots.txt asks for {delay} seconds between requests,"
                " longer than the policy allows"
            )
            raise FetchError(msg)
        return max(at_least, timedelta(seconds=seconds))


def _rules(*, status: int, text: str) -> tuple[str, ...]:
    if httpx.codes.is_success(status):
        return tuple(text.splitlines())
    # As RFC 9309 has it: a 4xx means no rules are published, so none apply.
    # That includes 401 and 403, which is what a storage bucket that cannot be
    # listed answers for a file it does not hold
    if httpx.codes.is_client_error(status):
        return EVERYTHING
    return NOTHING


def text_of(*, chunks: Iterable[bytes]) -> str:
    # The lines that end within the first LARGEST bytes, a line ending in CR,
    # LF or both, as RFC 9309 and the parser have it. A line cut through is
    # left out, as half a rule may allow what the whole one does not. With no
    # line end that far, there is no whole line to keep, and keeping none
    # would allow everything the rules past it may refuse, so it is refused
    kept = bytearray()
    for chunk in chunks:
        kept += chunk
        if len(kept) > LARGEST:
            end = max(kept.rfind(b"\n", 0, LARGEST), kept.rfind(b"\r", 0, LARGEST))
            if end < 0:
                msg = f"robots.txt has no line end in its first {LARGEST} bytes"
                raise FetchError(msg)
            del kept[end + 1 :]
            break
    return kept.decode("utf-8", errors="replace")
