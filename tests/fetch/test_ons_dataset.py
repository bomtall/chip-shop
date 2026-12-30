from typing import TYPE_CHECKING
from urllib.parse import urljoin

import pytest

from fryer.core.declaration import Source
from fryer.fetch import ons_dataset
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.fetch.local import Reply, Routes, at, mock_transport, sleeper
from tests.fetch.ons_pages import XLSX, Edition, dataset_page, file_link

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

SITE = "https://www.example.org"
PATH = "/economy/synthetic/datasets/syntheticflights"
PAGE = f"{SITE}{PATH}"
PREFIX, SUFFIX = "syntheticflightsdataset", ".xlsx"
PARAMS = {
    "media_type": XLSX,
    "filename_prefix": PREFIX,
    "filename_suffix": SUFFIX,
    "sheet": "1.Daily Flights",
    "header": "A5",
}
# Named for the day of its release, in the edition current
FILENAME = f"{PREFIX}171226.xlsx"
FILE = f"{SITE}{file_link(path=PATH, edition='current', filename=FILENAME)}"
# A frozen edition beside it, holding a file named alike
FROZEN = Edition(name="9february2023", files=(f"{PREFIX}0902231.xlsx",))
DATA = b"PK\x03\x04 synthetic workbook"
# The file's SHA-1, as Cloudflare sends it for the copy it holds
ETAG = 'W/"0a1b2c3d4e5f60718293a4b5c6d7e8f901234567--gzip"'
ROBOTS = f"{SITE}/robots.txt"


def _source(*, params: Mapping[str, str | int | bool] = PARAMS) -> Source:
    return Source(
        fetch="ons_dataset",
        url=PAGE,
        hosts=("www.example.org",),
        terms="Synthetic test data",
        params=dict(params),
    )


SERVED = Reply(
    status=200,
    headers={"content-type": f"{XLSX};charset=utf-8", "etag": ETAG},
    body=DATA,
)


def _routes(*, editions: Sequence[Edition]) -> Routes:
    return Routes(
        replies={PAGE: [dataset_page(path=PATH, editions=editions)], FILE: [SERVED]}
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
        return ons_dataset.fetch(
            client=client,
            source=source,
            located=at(source=source, key="all"),
            into=into,
        )


def _probe(*, routes: Routes, source: Source) -> Probed:
    with _client(routes=routes) as client:
        return ons_dataset.probe(
            client=client, source=source, located=at(source=source, key="all")
        )


CURRENT = [Edition(name="current", files=(FILENAME,)), FROZEN]


def test_the_file_of_the_newest_edition_is_fetched_and_kept_as_served(
    tmp_path: Path,
) -> None:
    routes = _routes(editions=CURRENT)

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == DATA
    assert routes.places() == [ROBOTS, PAGE, FILE]
    # Recorded where the file is, which the next release moves
    assert download.url == download.final_url == FILE
    assert download.etag == ETAG
    # The page is not kept, only the file
    assert list(tmp_path.iterdir()) == [download.path]


def test_a_probe_asks_the_page_for_the_file_then_the_file_for_its_etag() -> None:
    routes = _routes(editions=CURRENT)

    probed = _probe(routes=routes, source=_source())

    assert [(seen.method, seen.at) for seen in routes.seen] == [
        ("GET", ROBOTS),
        ("GET", PAGE),
        ("HEAD", FILE),
    ]
    assert probed.url == FILE
    assert probed.etag == ETAG


def test_a_table_of_period_columns_is_found_and_asked_after_as_any_other(
    tmp_path: Path,
) -> None:
    # The build reads it long; the fetch and the probe pass the flag over
    source = _source(params={**PARAMS, "period_columns": True})
    routes = _routes(editions=CURRENT)

    download = _fetch(routes=routes, source=source, into=tmp_path)
    probed = _probe(routes=routes, source=source)

    assert download.path.read_bytes() == DATA
    assert routes.downloads() == [PAGE, FILE, PAGE]
    assert (download.etag, probed.etag) == (ETAG, ETAG)


def test_an_edition_a_release_is_read_by_its_first_edition_alone(
    tmp_path: Path,
) -> None:
    # Each week its own edition, named for its day, holding a file named alike
    newest = Edition(name="17december2026", files=(FILENAME,))
    older = Edition(name="10december2026", files=(f"{PREFIX}101226.xlsx",))
    url = f"{SITE}{file_link(path=PATH, edition=newest.name, filename=FILENAME)}"
    routes = Routes(
        replies={
            PAGE: [dataset_page(path=PATH, editions=[newest, older])],
            url: [SERVED],
        }
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == url
    assert routes.downloads() == [PAGE, url]


def _page_with(*, links: Sequence[str], editions: Sequence[Edition]) -> Reply:
    # The dataset's page with links of its own before its editions
    page = dataset_page(path=PATH, editions=editions)
    anchors = "".join(f'<a href="{href}">a link</a>' for href in links)
    body = page.body.replace(b"<h2>", anchors.encode() + b"<h2>", 1)
    return Reply(status=page.status, headers=page.headers, body=body)


@pytest.mark.parametrize(
    "href",
    [
        pytest.param(
            f"/file?uri={PATH}/current/previous/v3/{PREFIX}101226.xlsx",
            id="an earlier version",
        ),
        pytest.param(
            f"/file?uri=/economy/synthetic/datasets/other/2026/{PREFIX}1.xlsx",
            id="another dataset's file",
        ),
        pytest.param(
            f"/file?uri={PATH}other/2026/{PREFIX}1.xlsx",
            id="a dataset whose path starts alike",
        ),
        pytest.param(f"/file?uri={PATH}/2026", id="an edition without a file"),
        pytest.param(f"/file?uri={PATH}/2026/", id="a file without a name"),
        pytest.param(f"/files?uri={PATH}/2026/{PREFIX}1.xlsx", id="another route"),
        pytest.param(f"/file?url={PATH}/2026/{PREFIX}1.xlsx", id="no uri"),
        pytest.param(
            f"/file?uri={PATH}/2026/{PREFIX}1.xlsx&uri={PATH}/2025/{PREFIX}2.xlsx",
            id="two uris",
        ),
        pytest.param("http://[synthetic/file?uri=", id="no url"),
        pytest.param(f"/file?uri={PATH}/../{PREFIX}1.xlsx", id="the edition .."),
        pytest.param(f"/file?uri={PATH}/./{PREFIX}1.xlsx", id="the edition ."),
        pytest.param(
            f"/file?uri={PATH}/%2e%2e/{PREFIX}1.xlsx", id="the edition .. quoted"
        ),
        pytest.param(f"/file?uri={PATH}/2026/..", id="a file named .."),
    ],
)
def test_a_link_to_what_is_no_file_of_an_edition_is_passed_over(
    tmp_path: Path, href: str
) -> None:
    # Listed before the newest edition, where it would be taken for it
    routes = Routes(
        replies={PAGE: [_page_with(links=[href], editions=CURRENT)], FILE: [SERVED]}
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == FILE


LINK = file_link(path=PATH, edition="current", filename=FILENAME)


@pytest.mark.parametrize(
    "href",
    [
        pytest.param(LINK, id="as its button"),
        pytest.param(f"http://www.example.org{LINK}", id="by http"),
        pytest.param(f"https://files.example.org{LINK}", id="on another host"),
        pytest.param(f"{LINK}&lang=en", id="with a parameter more"),
        pytest.param(f"{LINK}#download", id="with a fragment"),
    ],
)
def test_a_file_linked_twice_is_one_file_fetched_from_the_pages_own_host(
    tmp_path: Path, href: str
) -> None:
    # A file is named by its uri, so a link above its edition's button that
    # names it too is the same file; the button, on the page's own scheme and
    # host and the first of those links as text, is the one fetched
    routes = Routes(
        replies={PAGE: [_page_with(links=[href], editions=CURRENT)], FILE: [SERVED]}
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == FILE
    assert routes.downloads() == [PAGE, FILE]


# Two links to one file on the page's own host, neither its button
ALIKE = [f"{LINK}&lang=en", f"{LINK}#download"]


@pytest.mark.parametrize("links", [ALIKE, ALIKE[::-1]], ids=["in order", "reordered"])
def test_the_url_a_file_is_fetched_from_holds_however_its_links_are_ordered(
    tmp_path: Path, links: list[str]
) -> None:
    # So a page that reorders its links is not taken for a file that moved
    url = urljoin(PAGE, f"{LINK}#download")
    routes = Routes(
        replies={PAGE: [_page_with(links=links, editions=[])], url: [SERVED]}
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == url


HTTP = f"http://www.example.org{LINK}"
# The refusal of a file linked by plain http alone, naming the link
BY_HTTP = (
    f"{PAGE} links to {FILENAME}, of its newest edition, current, by plain http"
    f" alone, {HTTP}, which would give up https"
)


def test_a_file_linked_by_http_alone_from_a_page_by_https_is_refused(
    tmp_path: Path,
) -> None:
    # Which would send in the clear what https keeps private
    routes = Routes(
        replies={PAGE: [_page_with(links=[HTTP], editions=[])], HTTP: [SERVED]}
    )

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert BY_HTTP in message
    assert routes.downloads() == [PAGE]


def test_a_newest_edition_linked_by_http_is_not_passed_over_for_an_older_one(
    tmp_path: Path,
) -> None:
    # Its link still marks it the newest, so the older edition's file, linked
    # from the site's root, is never read in its place
    older = Edition(name="10december2026", files=(f"{PREFIX}101226.xlsx",))
    url = f"{SITE}{file_link(path=PATH, edition=older.name, filename=older.files[0])}"
    routes = Routes(
        replies={
            PAGE: [_page_with(links=[HTTP], editions=[older])],
            url: [SERVED],
            HTTP: [SERVED],
        }
    )

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert BY_HTTP in message
    assert routes.downloads() == [PAGE]


def test_a_file_of_another_name_in_the_newest_edition_is_passed_over(
    tmp_path: Path,
) -> None:
    # As a supplementary table beside the dataset's own
    current = Edition(name="current", files=("syntheticnotes171226.xlsx", FILENAME))
    routes = _routes(editions=[current, FROZEN])

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == FILE


def _refused(*, routes: Routes, source: Source, into: Path) -> str:
    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=source, into=into)
    return str(raised.value)


def test_a_page_that_links_to_no_file_of_its_dataset_is_refused(
    tmp_path: Path,
) -> None:
    # As a page laid out anew, or one of another dataset
    routes = _routes(editions=[])

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert f"{PAGE} links to no file of its dataset" in message
    assert routes.downloads() == [PAGE]


def test_a_newest_edition_with_no_file_so_named_is_refused_naming_its_files(
    tmp_path: Path,
) -> None:
    # As a release that names its file anew; the frozen edition's file, named
    # alike, is not read in its place
    renamed = Edition(name="current", files=("syntheticflights171226.xlsx",))
    routes = _routes(editions=[renamed, FROZEN])

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert (
        f"the newest edition of {PAGE}, current, holds no file named"
        f" {PREFIX}...{SUFFIX}; the files it holds: syntheticflights171226.xlsx"
    ) in message
    assert routes.downloads() == [PAGE]


def test_a_newest_edition_with_two_files_so_named_is_refused(tmp_path: Path) -> None:
    # Which a key reads is not for a run to guess
    two = Edition(name="current", files=(FILENAME, f"{PREFIX}171226revised.xlsx"))
    routes = _routes(editions=[two, FROZEN])

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert (
        f"the newest edition of {PAGE}, current, holds 2 files named"
        f" {PREFIX}...{SUFFIX}, so which one a key reads is not known: {FILENAME},"
        f" {PREFIX}171226revised.xlsx"
    ) in message


@pytest.mark.parametrize(
    "params",
    [
        pytest.param(
            {name: value for name, value in PARAMS.items() if name != "sheet"},
            id="no sheet",
        ),
        pytest.param(
            {
                name: value
                for name, value in PARAMS.items()
                if name != "filename_prefix"
            },
            id="no prefix",
        ),
        pytest.param({**PARAMS, "edition": "current"}, id="one it does not read"),
        pytest.param({**PARAMS, "header": 5}, id="a header that is no text"),
        pytest.param({**PARAMS, "filename_suffix": ""}, id="an empty suffix"),
        pytest.param({**PARAMS, "period_columns": 1}, id="no flag of periods"),
    ],
)
def test_a_source_without_its_params_asks_nothing(
    tmp_path: Path, params: Mapping[str, str | int | bool]
) -> None:
    routes = _routes(editions=CURRENT)

    message = _refused(routes=routes, source=_source(params=params), into=tmp_path)

    assert (
        "ons_dataset needs params.media_type, params.filename_prefix,"
        " params.filename_suffix, params.sheet and params.header, each text, and"
        " no others"
    ) in message
    assert routes.seen == []


def test_a_probe_of_a_source_without_its_params_asks_nothing() -> None:
    routes = _routes(editions=CURRENT)
    params = {name: value for name, value in PARAMS.items() if name != "header"}

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source(params=params))

    assert "ons_dataset needs params.media_type" in str(raised.value)
    assert routes.seen == []


def test_a_page_that_is_not_utf_8_is_refused(tmp_path: Path) -> None:
    page = dataset_page(path=PATH, editions=CURRENT)
    body = page.body.replace(b"Synthetic dataset", b"Synth\xe9tic dataset", 1)
    routes = Routes(
        replies={PAGE: [Reply(status=200, headers=page.headers, body=body)]}
    )

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert f"{PAGE} is not text in UTF-8" in message


def test_a_page_served_as_another_type_is_refused(tmp_path: Path) -> None:
    # As the JSON the ONS serves at the page's path with /data after it
    routes = Routes(
        replies={
            PAGE: [
                Reply(
                    status=200, headers={"content-type": "application/json"}, body=b"{}"
                )
            ]
        }
    )

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert f"{PAGE} served application/json, not text/html" in message


def test_a_file_on_a_host_the_source_does_not_declare_is_not_asked_for(
    tmp_path: Path,
) -> None:
    # The page names where the file is, so it is held to the declared hosts
    elsewhere = f"https://files.example.net/file?uri={PATH}/current/{FILENAME}"
    page = _page_with(links=[elsewhere], editions=[])
    routes = Routes(replies={PAGE: [page], elsewhere: [SERVED]})

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert "is on files.example.net, which the source does not declare" in message
    assert routes.downloads() == [PAGE]


def test_a_file_served_as_another_type_is_refused(tmp_path: Path) -> None:
    # As an error page sent with a 200
    page = Reply(status=200, headers={"content-type": "text/html"}, body=b"<p>no</p>")
    routes = Routes(
        replies={PAGE: [dataset_page(path=PATH, editions=CURRENT)], FILE: [page]}
    )

    message = _refused(routes=routes, source=_source(), into=tmp_path)

    assert f"{FILE} served text/html, not {XLSX}" in message
