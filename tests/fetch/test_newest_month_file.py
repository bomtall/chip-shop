from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.fetch import newest_month_file
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.located import locate
from fryer.fetch.policy import POLITE
from tests.fetch.local import (
    CSV,
    DATA,
    NOT_FOUND,
    Reply,
    Routes,
    at,
    mock_transport,
    sleeper,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

SITE = "https://files.example.test"
FOLDER = f"{SITE}/trend-data/synthetic-index/"
ROBOTS = f"{SITE}/robots.txt"
PREFIX, SUFFIX = "synthetic-full-file-", ".csv"
PARAMS = {
    "media_type": CSV,
    "filename_prefix": PREFIX,
    "filename_suffix": SUFFIX,
    "months_back": 3,
}
ETAG = '"0a1b2c3d4e5f60718293a4b5c6d7e8f9-5"'
SERVED = Reply(status=200, headers={"content-type": CSV, "etag": ETAG}, body=DATA)


def _file(*, month: str) -> str:
    return f"{FOLDER}{PREFIX}{month}{SUFFIX}"


# The clock reads 1 November 2026: its month, then the three before it
NOVEMBER, OCTOBER, SEPTEMBER, AUGUST = (
    _file(month=month) for month in ("2026-11", "2026-10", "2026-09", "2026-08")
)


def _source(*, params: Mapping[str, str | int | bool] = PARAMS) -> Source:
    return Source(
        fetch="newest_month_file",
        url=FOLDER,
        hosts=("files.example.test",),
        terms="Synthetic test data",
        params=dict(params),
    )


def _client(*, routes: Routes) -> HttpClient:
    sleep = sleeper()
    return HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    )


def _fetch(*, routes: Routes, source: Source, into: Path) -> Download:
    with _client(routes=routes) as client:
        return newest_month_file.fetch(
            client=client,
            source=source,
            located=at(source=source, key="all"),
            into=into,
        )


def _probe(*, routes: Routes, source: Source, fetched: str | None) -> Probed:
    # fetched is where the key was last fetched from, if it was
    located = locate(source=source, keys=None, key="all", listed=None, fetched=fetched)
    with _client(routes=routes) as client:
        return newest_month_file.probe(client=client, source=source, located=located)


def _asked(*, routes: Routes) -> list[tuple[str, str]]:
    return [(seen.method, seen.at) for seen in routes.seen if seen.at != ROBOTS]


def test_a_probe_asks_after_each_month_back_from_the_clocks_until_one_is_there() -> (
    None
):
    # September's is the newest the source holds; August's, also held, is
    # older, so never asked after
    routes = Routes(replies={SEPTEMBER: [SERVED], AUGUST: [SERVED]})

    probed = _probe(routes=routes, source=_source(), fetched=None)

    assert _asked(routes=routes) == [
        ("HEAD", NOVEMBER),
        ("HEAD", OCTOBER),
        ("HEAD", SEPTEMBER),
    ]
    assert probed.url == SEPTEMBER
    assert probed.etag == ETAG


def test_the_newest_months_file_is_fetched_and_kept_at_its_own_url(
    tmp_path: Path,
) -> None:
    routes = Routes(replies={OCTOBER: [SERVED], SEPTEMBER: [SERVED]})

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == DATA
    # robots.txt, then the months asked after, then the file fetched
    assert routes.places() == [ROBOTS, NOVEMBER, OCTOBER, OCTOBER]
    assert routes.downloads() == [OCTOBER]
    # Recorded where the file is, which the next month's moves
    assert download.url == download.final_url == OCTOBER
    assert download.etag == ETAG


def test_a_file_named_for_the_clocks_own_month_is_the_newest() -> None:
    routes = Routes(replies={NOVEMBER: [SERVED], OCTOBER: [SERVED]})

    probed = _probe(routes=routes, source=_source(), fetched=None)

    assert _asked(routes=routes) == [("HEAD", NOVEMBER)]
    assert probed.url == NOVEMBER


def test_no_file_for_any_month_asked_fails_and_asks_no_further() -> None:
    # A source a month later than it may be: July's is there, but too old to
    # be taken for the newest
    july = _file(month="2026-07")
    routes = Routes(replies={july: [SERVED]})

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source(), fetched=None)

    assert _asked(routes=routes) == [
        ("HEAD", NOVEMBER),
        ("HEAD", OCTOBER),
        ("HEAD", SEPTEMBER),
        ("HEAD", AUGUST),
    ]
    assert (
        f"{FOLDER} holds no file named {PREFIX}<month>{SUFFIX} for any month from"
        " 2026-11 back to 2026-08: each answered 404"
    ) in str(raised.value)


def test_months_back_of_none_asks_after_the_clocks_month_alone() -> None:
    routes = Routes(replies={OCTOBER: [SERVED]})

    with pytest.raises(FetchError) as raised:
        _probe(
            routes=routes,
            source=_source(params={**PARAMS, "months_back": 0}),
            fetched=None,
        )

    assert _asked(routes=routes) == [("HEAD", NOVEMBER)]
    assert "for any month from 2026-11 back to 2026-11" in str(raised.value)


def test_an_answer_that_is_neither_a_file_nor_not_found_fails_at_once() -> None:
    # A refusal is not a month still to come, so September's, held, is not
    # taken for the newest
    routes = Routes(
        replies={
            NOVEMBER: [NOT_FOUND],
            OCTOBER: [Reply(status=403)],
            SEPTEMBER: [SERVED],
        }
    )

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source(), fetched=None)

    assert f"{OCTOBER} answered 403" in str(raised.value)
    assert _asked(routes=routes) == [("HEAD", NOVEMBER), ("HEAD", OCTOBER)]


def test_a_month_before_the_one_last_fetched_is_never_asked_after() -> None:
    # October's file, which the key was last fetched from, answers 404, as one
    # withdrawn would: September's, held, is not taken for the newest, so
    # readers are not put back on the release before
    routes = Routes(replies={SEPTEMBER: [SERVED]})

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source(), fetched=OCTOBER)

    assert _asked(routes=routes) == [("HEAD", NOVEMBER), ("HEAD", OCTOBER)]
    assert (
        f"{FOLDER} holds no file named {PREFIX}<month>{SUFFIX} for any month from"
        f" 2026-11 back to 2026-10, the month of {OCTOBER}, which the key was last"
        " fetched from: no older file is taken for the newest"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("held", "newest"),
    [(OCTOBER, OCTOBER), (SEPTEMBER, OCTOBER)],
    ids=["same", "newer"],
)
def test_the_month_last_fetched_or_a_newer_one_is_taken(held: str, newest: str) -> None:
    routes = Routes(replies={OCTOBER: [SERVED], SEPTEMBER: [SERVED]})

    probed = _probe(routes=routes, source=_source(), fetched=held)

    assert probed.url == newest


@pytest.mark.parametrize(
    "fetched",
    [
        f"https://elsewhere.example.test/{PREFIX}2026-10{SUFFIX}",
        _file(month="2026-10-revised"),
        f"{FOLDER}{PREFIX}2026-10.xlsx",
    ],
    ids=["another_folder", "no_month", "another_suffix"],
)
def test_a_last_fetch_this_source_does_not_name_so_is_not_compared(
    fetched: str,
) -> None:
    # As one from before the declaration moved the file, which a person did
    routes = Routes(replies={SEPTEMBER: [SERVED]})

    probed = _probe(routes=routes, source=_source(), fetched=fetched)

    assert probed.url == SEPTEMBER


def test_a_file_served_as_another_type_is_not_kept(tmp_path: Path) -> None:
    page = Reply(status=200, headers={"content-type": "text/html"}, body=b"<p>hi</p>")
    routes = Routes(replies={NOVEMBER: [page]})

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert f"{NOVEMBER} served text/html, not {CSV}" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "params",
    [
        {key: value for key, value in PARAMS.items() if key != "months_back"},
        {**PARAMS, "months_back": "3"},
        {**PARAMS, "months_back": -1},
        {**PARAMS, "sheet": "1"},
    ],
    ids=["left_out", "as_text", "below_nought", "with_another_param"],
)
def test_a_source_without_what_it_reads_alone_asks_nothing(
    tmp_path: Path, params: Mapping[str, str | int | bool]
) -> None:
    routes = Routes(replies={NOVEMBER: [SERVED]})

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(params=params), into=tmp_path)

    # The number it needs is named as one, not as text
    assert (
        "newest_month_file needs params.media_type, params.filename_prefix,"
        " params.filename_suffix and params.months_back, and no others: "
    ) in str(raised.value)
    assert "how many months before the clock's the newest may be named for" in str(
        raised.value
    )
    assert routes.seen == []
