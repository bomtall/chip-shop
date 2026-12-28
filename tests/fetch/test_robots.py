from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.fetch.errors import FetchError
from fryer.fetch.robots import AGENT, LARGEST, USER_AGENT, Robots, text_of

if TYPE_CHECKING:
    from collections.abc import Iterator

FILE = "https://files.example.test/data/a.csv"
SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)


def test_the_user_agent_names_the_project_and_nobody() -> None:
    assert USER_AGENT.startswith(AGENT)
    assert "chip-shop" in USER_AGENT
    assert "@" not in USER_AGENT
    assert USER_AGENT.isascii()


def test_rules_for_this_agent_are_followed() -> None:
    robots = Robots(
        status=200,
        text=f"User-agent: {AGENT}\nDisallow: /data/\n\nUser-agent: *\nAllow: /\n",
    )

    assert not robots.allows(url=FILE)
    assert robots.allows(url="https://files.example.test/other/a.csv")


def test_rules_for_every_agent_are_followed() -> None:
    robots = Robots(status=200, text="User-agent: *\nDisallow: /\n")

    assert not robots.allows(url=FILE)


def test_rules_for_another_agent_are_not_ours() -> None:
    robots = Robots(status=200, text="User-agent: otherbot\nDisallow: /\n")

    assert robots.allows(url=FILE)


@pytest.mark.parametrize("status", [401, 403, 404, 410])
def test_no_rules_published_allow_everything(status: int) -> None:
    # The body is an error page, not rules, so what it seems to say is ignored
    robots = Robots(status=status, text="User-agent: *\nDisallow: /\n")

    assert robots.allows(url=FILE)


@pytest.mark.parametrize("status", [304, 501])
def test_rules_the_site_will_not_show_refuse_everything(status: int) -> None:
    robots = Robots(status=status, text="User-agent: *\nAllow: /\n")

    assert not robots.allows(url=FILE)


def test_a_crawl_delay_slows_requests_down() -> None:
    robots = Robots(status=200, text="User-agent: *\nCrawl-delay: 10\n")

    assert robots.interval(at_least=SECOND, at_most=MINUTE) == timedelta(seconds=10)


def test_a_crawl_delay_never_speeds_requests_up() -> None:
    robots = Robots(status=200, text="User-agent: *\nCrawl-delay: 1\n")

    assert robots.interval(at_least=timedelta(seconds=5), at_most=MINUTE) == timedelta(
        seconds=5
    )


def test_without_a_crawl_delay_the_interval_stands() -> None:
    robots = Robots(status=404, text="")

    assert robots.interval(at_least=SECOND, at_most=MINUTE) == SECOND


def test_a_crawl_delay_as_long_as_a_run_waits_is_kept() -> None:
    robots = Robots(status=200, text="User-agent: *\nCrawl-delay: 60\n")

    assert robots.interval(at_least=SECOND, at_most=MINUTE) == MINUTE


# The last is a whole number too large to be a float
@pytest.mark.parametrize("delay", ["61", "9" * 20, "1" + "0" * 400])
def test_a_crawl_delay_longer_than_a_run_waits_is_given_up_on(delay: str) -> None:
    robots = Robots(status=200, text=f"User-agent: *\nCrawl-delay: {delay}\n")

    with pytest.raises(FetchError) as raised:
        robots.interval(at_least=SECOND, at_most=MINUTE)

    assert f"robots.txt asks for {delay} seconds between requests" in str(raised.value)


def test_a_robots_txt_is_read_whole_as_it_comes() -> None:
    chunks = (b"User-agent: *\n", b"Disallow: /da", b"ta/\n")

    assert text_of(chunks=chunks) == "User-agent: *\nDisallow: /data/\n"


def test_a_robots_txt_is_read_no_further_than_its_largest() -> None:
    kept = b"User-agent: *\n" + b"#" * (LARGEST - 20) + b"\n"
    # A rule that ends past the largest, and more after it that is never asked for
    cut = b"Disallow: /data/\n"

    def chunks() -> Iterator[bytes]:
        yield kept
        yield cut
        pytest.fail("read past the largest")

    assert text_of(chunks=chunks()) == kept.decode()


# Past the digits Python converts, then a request rate, which the parser
# reads as numbers too
@pytest.mark.parametrize(
    "line", ["Crawl-delay: " + "9" * 5000, "Request-rate: " + "9" * 5000 + "/1"]
)
def test_a_delay_too_long_to_read_is_given_up_on(line: str) -> None:
    with pytest.raises(FetchError) as raised:
        Robots(status=200, text=f"User-agent: *\n{line}\n")

    assert "robots.txt asks for a delay too long to read as a number" in str(
        raised.value
    )


@pytest.mark.parametrize("end", [b"\r", b"\r\n"])
def test_a_robots_txt_is_cut_on_any_line_end(end: bytes) -> None:
    kept = b"User-agent: *" + end + b"Disallow: /" + end
    padding = b"#" * LARGEST + end

    text = text_of(chunks=(kept, padding))

    assert text == kept.decode()
    assert not Robots(status=200, text=text).allows(url=FILE)


def test_a_robots_txt_with_no_line_end_within_its_largest_is_refused() -> None:
    with pytest.raises(FetchError) as raised:
        text_of(chunks=(b"#" * LARGEST, b"#\nUser-agent: *\nDisallow: /\n"))

    assert f"robots.txt has no line end in its first {LARGEST} bytes" in str(
        raised.value
    )
