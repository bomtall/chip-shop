from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.fetch import govuk_attachment
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.located import locate
from fryer.fetch.policy import POLITE
from tests.fetch.govuk_pages import attachment, content_item, json_reply
from tests.fetch.local import CSV, Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

SITE = "www.example.org"
ASSETS = "assets.example.org"
PAGE = f"https://{SITE}/api/content/government/statistical-data-sets/synthetic-use"
PREFIX, SUFFIX = "synthetic_region_stacked_", ".csv"
PARAMS = {"media_type": CSV, "filename_prefix": PREFIX, "filename_suffix": SUFFIX}
# As the asset host names a file: a folder of the upload's own id, then its name
FILE = f"https://{ASSETS}/media/0a1b2c3d4e5f60718293a4b5/{PREFIX}2005-2025.csv"
DATA = b"Year,Code,Region,All_consumption_GWh\r\n2025,E99000001,Synthetic,1.5\r\n"
ETAG = '"0a1b2c3d-49"'
UPLOADED = "Tue, 15 Dec 2026 16:08:36 GMT"
UPDATED = "2026-12-17T09:30:02+00:00"
ROBOTS = [f"https://{host}/robots.txt" for host in (SITE, ASSETS)]


def _source(*, params: Mapping[str, str | int] = PARAMS) -> Source:
    return Source(
        fetch="govuk_attachment",
        url=PAGE,
        hosts=(SITE, ASSETS),
        terms="Synthetic test data",
        params=dict(params),
    )


# An HTML publication, which has no filename
HTML = {
    "attachment_type": "html",
    "title": "Synthetic notes",
    "url": f"https://{SITE}/government/statistics/synthetic-notes",
}
# Neither a file of another table nor an HTML publication is read
OTHERS = [
    attachment(
        filename="synthetic_LA_stacked_2005-2025.csv",
        url=f"https://{ASSETS}/media/0a1b/synthetic_LA_stacked_2005-2025.csv",
        size=len(DATA),
    ),
    HTML,
]
CURRENT = attachment(filename=f"{PREFIX}2005-2025.csv", url=FILE, size=len(DATA))

SERVED = Reply(
    status=200,
    headers={"content-type": CSV, "etag": ETAG, "last-modified": UPLOADED},
    body=DATA,
)


def _routes(*, page: Reply) -> Routes:
    return Routes(replies={PAGE: [page], FILE: [SERVED]})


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
        return govuk_attachment.fetch(
            client=client,
            source=source,
            located=at(source=source, key="all"),
            into=into,
        )


def _probe(*, routes: Routes, source: Source) -> Probed:
    with _client(routes=routes) as client:
        return govuk_attachment.probe(
            client=client, source=source, located=at(source=source, key="all")
        )


def test_the_file_the_page_attaches_is_fetched_and_kept_as_served(
    tmp_path: Path,
) -> None:
    routes = _routes(page=content_item(attachments=[*OTHERS, CURRENT], updated=UPDATED))

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == DATA
    assert routes.places() == [ROBOTS[0], PAGE, ROBOTS[1], FILE]
    # Recorded where the file is, which the next release moves
    assert download.url == download.final_url == FILE
    assert download.etag == ETAG
    assert download.last_modified == datetime(2026, 12, 15, 16, 8, 36, tzinfo=UTC)
    # The page is not kept, only the file
    assert list(tmp_path.iterdir()) == [download.path]


def test_a_probe_asks_the_page_alone_for_the_file_and_its_size() -> None:
    routes = _routes(page=content_item(attachments=[CURRENT, *OTHERS], updated=UPDATED))

    probed = _probe(routes=routes, source=_source())

    assert routes.downloads() == [PAGE]
    assert probed.url == FILE
    assert probed.size == len(DATA)
    assert probed.etag is None
    assert probed.last_modified is None


@pytest.mark.parametrize("size", [None, "73497", 7.5])
def test_a_probe_of_a_file_whose_size_is_not_given_gives_none(size: object) -> None:
    attached = {**CURRENT, "file_size": size}
    routes = _routes(page=content_item(attachments=[attached], updated=UPDATED))

    probed = _probe(routes=routes, source=_source())

    assert probed.size is None


def test_a_file_of_no_size_is_still_fetched(tmp_path: Path) -> None:
    # The size is for the probe alone
    attached = {key: value for key, value in CURRENT.items() if key != "file_size"}
    routes = _routes(page=content_item(attachments=[attached], updated=UPDATED))

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == DATA


@pytest.mark.parametrize(
    ("filename", "prefix", "suffix"),
    [
        # Another table's file
        ("synthetic_LA_stacked_2005-2025.csv", PREFIX, SUFFIX),
        # The table as a spreadsheet
        (f"{PREFIX}2005-2025.xlsx", PREFIX, SUFFIX),
        # Its start and end read from the same letters
        ("synthetic_2025.csv", "synthetic_2025", "2025.csv"),
    ],
)
def test_a_page_that_attaches_no_file_so_named_is_refused(
    tmp_path: Path, filename: str, prefix: str, suffix: str
) -> None:
    params = {**PARAMS, "filename_prefix": prefix, "filename_suffix": suffix}
    routes = _routes(
        page=content_item(
            attachments=[attachment(filename=filename, url=FILE, size=len(DATA))],
            updated=UPDATED,
        )
    )

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(params=params), into=tmp_path)

    assert (
        f"{PAGE} attaches no file named {prefix}...{suffix}; the files it attaches:"
        f" {filename}"
    ) in str(raised.value)
    assert FILE not in routes.places()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("attachments", "names"),
    [
        # A release named anew, beside another table's file, and an HTML
        # publication, which has no name to give
        (
            [
                *OTHERS,
                attachment(
                    filename="synthetic_region_2005-2026.csv", url=FILE, size=len(DATA)
                ),
            ],
            "synthetic_LA_stacked_2005-2025.csv, synthetic_region_2005-2026.csv",
        ),
        # No file at all
        ([HTML], "none"),
    ],
)
def test_a_page_that_attaches_no_file_so_named_names_those_it_does(
    attachments: list[object], names: str
) -> None:
    # So a release that names its file anew is declared again without asking
    # the page by hand
    routes = _routes(page=content_item(attachments=attachments, updated=UPDATED))

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source())

    assert (
        f"{PAGE} attaches no file named {PREFIX}...{SUFFIX}; the files it attaches:"
        f" {names}"
    ) in str(raised.value)
    assert routes.downloads() == [PAGE]


def test_a_file_named_by_its_start_and_end_alone_is_read(tmp_path: Path) -> None:
    named = attachment(filename=f"{PREFIX}{SUFFIX}", url=FILE, size=len(DATA))
    routes = _routes(page=content_item(attachments=[named], updated=UPDATED))

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == FILE


def test_a_page_that_attaches_two_files_so_named_is_refused() -> None:
    # As a page holding last year's file beside this year's would
    older = attachment(
        filename=f"{PREFIX}2005-2024.csv",
        url=f"https://{ASSETS}/media/0a0a/{PREFIX}2005-2024.csv",
        size=len(DATA),
    )
    routes = _routes(page=content_item(attachments=[CURRENT, older], updated=UPDATED))

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source())

    assert (
        f"{PAGE} attaches 2 files named {PREFIX}...{SUFFIX}, so which one a key"
        f" reads is not known: {PREFIX}2005-2025.csv, {PREFIX}2005-2024.csv"
    ) in str(raised.value)


# Each edition named by the day it was published, the newest no more than 15
# months before the clock's, which starts on 1 November 2026
DATED = {
    **PARAMS,
    "filename_prefix": "synthetic_use_",
    "filename_date": "%d%b%y",
    "months_back": 15,
}


def _edition(*, name: str) -> dict[str, object]:
    return attachment(filename=name, url=f"https://{ASSETS}/media/0a/{name}", size=1)


@pytest.mark.parametrize(
    ("attached", "last", "refused"),
    [
        pytest.param(
            ["synthetic_use_6Nov25.csv"],
            f"https://{ASSETS}/media/0a17Sep26/synthetic_use_17Sep26.csv",
            "of 2026-09-17 or later, the day of"
            f" https://{ASSETS}/media/0a17Sep26/synthetic_use_17Sep26.csv, which the"
            " key was last fetched from",
            # As the page would attach once this year's edition were withdrawn
            id="older than the last fetched",
        ),
        pytest.param(
            ["synthetic_use_17Jun25.csv", "synthetic_Use_16Sep26.csv"],
            None,
            "of 2025-08 or later, params.months_back's 15 months before the clock's"
            " month, 2026-11, its newest being of 2025-06-17",
            # As it would once an edition were named otherwise
            id="older than the source allows",
        ),
    ],
)
def test_an_edition_older_than_readers_may_be_given_is_never_taken(
    tmp_path: Path, attached: list[str], last: str | None, refused: str
) -> None:
    source = _source(params=DATED)
    located = locate(source=source, keys=None, key="all", listed=None, fetched=last)
    page = content_item(
        attachments=[_edition(name=name) for name in attached], updated=UPDATED
    )
    routes = Routes(replies={PAGE: [page, page]})

    with _client(routes=routes) as client, pytest.raises(FetchError) as probed:
        govuk_attachment.probe(client=client, source=source, located=located)
    with _client(routes=routes) as client, pytest.raises(FetchError) as fetched:
        govuk_attachment.fetch(
            client=client, source=source, located=located, into=tmp_path
        )

    for raised in (probed, fetched):
        assert (
            f"{PAGE} attaches no file named synthetic_use_...{SUFFIX} {refused}"
        ) in str(raised.value)
    assert routes.downloads() == [PAGE, PAGE]
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "body",
    [
        # A content item of no attachments, as a page of text alone is
        {"base_path": "/guidance/synthetic", "details": {"body": "<p>Synthetic</p>"}},
        {"details": {"attachments": {"first": CURRENT}}},
        [CURRENT],
    ],
)
def test_what_is_not_a_page_of_attachments_is_refused(
    tmp_path: Path, body: object
) -> None:
    routes = _routes(page=json_reply(body=body))

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert f"{PAGE} answered with what is not a GOV.UK page of attachments" in str(
        raised.value
    )


def test_a_page_that_is_not_json_is_refused(tmp_path: Path) -> None:
    headers = {"content-type": "application/json"}
    routes = _routes(page=Reply(status=200, headers=headers, body=b"<p>busy</p>"))

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert "is not a GOV.UK page of attachments" in str(raised.value)


def test_a_file_served_as_a_page_is_never_kept(tmp_path: Path) -> None:
    page = Reply(status=200, headers={"content-type": "text/html"}, body=b"<p>no</p>")
    routes = Routes(
        replies={
            PAGE: [content_item(attachments=[CURRENT], updated=UPDATED)],
            FILE: [page],
        },
    )

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert f"{FILE} served text/html, not {CSV}" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_a_file_attached_from_a_host_not_declared_is_refused(tmp_path: Path) -> None:
    elsewhere = "https://files.example.net/synthetic_region_stacked_2005-2025.csv"
    routes = _routes(
        page=content_item(
            attachments=[
                attachment(filename=f"{PREFIX}x.csv", url=elsewhere, size=len(DATA))
            ],
            updated=UPDATED,
        )
    )

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert "is on files.example.net, which the source does not declare" in str(
        raised.value
    )
    assert elsewhere not in routes.places()


@pytest.mark.parametrize(
    "params",
    [
        {"media_type": CSV, "filename_prefix": PREFIX},
        {"media_type": CSV, "filename_suffix": SUFFIX},
        {"filename_prefix": PREFIX, "filename_suffix": SUFFIX},
        {**PARAMS, "filename_prefix": ""},
        {**PARAMS, "filename_suffix": 2025},
        # One more, as an encoding would be, which is not read, so a source
        # is never taken as read in it
        {**PARAMS, "encoding": "windows-1252"},
    ],
)
def test_a_source_without_what_govuk_attachment_reads_alone_asks_nothing(
    tmp_path: Path, params: Mapping[str, str | int]
) -> None:
    routes = _routes(page=content_item(attachments=[CURRENT], updated=UPDATED))
    source = _source(params=params)

    with pytest.raises(FetchError) as fetched:
        _fetch(routes=routes, source=source, into=tmp_path)
    with pytest.raises(FetchError) as probed:
        _probe(routes=routes, source=source)

    expected = (
        "govuk_attachment needs params.media_type, params.filename_prefix and"
        " params.filename_suffix, each text, and no others"
    )
    assert expected in str(fetched.value)
    assert expected in str(probed.value)
    assert routes.seen == []
