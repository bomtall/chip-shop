from datetime import timedelta
from urllib.robotparser import RobotFileParser

import httpx

from fryer.fetch.errors import FetchError

# The name a robots.txt addresses this fetcher by, and the start of its user agent
AGENT = "chip-shop-fryer"
# Names the project and what it does, and nothing about who runs it or where
USER_AGENT = f"{AGENT} (scheduled fetches of public UK datasets)"
PATH = "/robots.txt"
# Rules as a robots.txt would write them, so one parser decides every case
NOTHING = ("User-agent: *", "Disallow: /")
EVERYTHING: tuple[str, ...] = ()


class Robots:
    # What one origin's robots.txt allows this fetcher

    def __init__(self, *, status: int, text: str) -> None:
        self._parser = RobotFileParser()
        self._parser.parse(_rules(status=status, text=text))

    def allows(self, *, url: str) -> bool:
        return self._parser.can_fetch(AGENT, url)

    def interval(self, *, at_least: timedelta, at_most: timedelta) -> timedelta:
        # A crawl delay can only slow requests down, never speed them up. One
        # longer than a run would wait is given up on, as a long Retry-After is,
        # and compared before it becomes a timedelta, which a huge one overflows
        delay = self._parser.crawl_delay(AGENT)
        if delay is None:
            return at_least
        seconds = float(delay)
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
