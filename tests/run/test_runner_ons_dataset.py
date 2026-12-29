import shutil
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.examples.zipped import zip_folder
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.fetch.ons_pages import XLSX, Edition, dataset_page, file_link
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

FLIGHTS = "ons.uk_flights"
RAW = f"raw.{FLIGHTS}"
KEY = "all"
SITE = "https://www.ons.gov.uk"
PATH = "/economy/economicoutputandproductivity/output/datasets/dailyukflights"
PAGE = f"{SITE}{PATH}"
# Each week's file named for its day in the edition current, beside a frozen
# edition holding a file named alike
FILENAME = "dailyukflightsdataset171226.xlsx"
RELEASED_FILENAME = "dailyukflightsdataset241226.xlsx"
FROZEN = Edition(name="9february2023", files=("dailyukflightsdataset0902231.xlsx",))
FILE = f"{SITE}{file_link(path=PATH, edition='current', filename=FILENAME)}"
RELEASED = (
    f"{SITE}{file_link(path=PATH, edition='current', filename=RELEASED_FILENAME)}"
)
# The SHA-1 of each file, as Cloudflare sends it
FIRST, SECOND = 'W/"' + "a" * 40 + '--gzip"', '"' + "b" * 40 + '"'
# The day a release adds, 11 January 2019, after the fixture's last
ADDED = (
    '<row r="15"><c r="A15" s="1"><v>43476</v></c><c r="B15"><v>5101</v></c>'
    '<c r="C15"><v>5003</v></c><c r="D15"><v>5679</v></c><c r="E15"><v>5634</v>'
    "</c></row>\n"
)


def _workbook(*, tmp_path: Path, added: bool) -> bytes:
    # The fixture as served, or with a day more, zipped as the ONS serves it
    folder = tmp_path / ("released" if added else "fixture")
    shutil.copytree(fixtures(asset=FLIGHTS)[KEY], folder, dirs_exist_ok=True)
    if added:
        sheet = folder / "xl/worksheets/sheet4.xml"
        text = sheet.read_text(encoding="utf-8")
        sheet.write_text(text.replace("</sheetData>", f"{ADDED}</sheetData>", 1))
    return zip_folder(folder=folder, to=tmp_path / f"{folder.name}.xlsx").read_bytes()


def _routes(*, filename: str, body: bytes, etag: str) -> Routes:
    # The page, its edition current holding the one file, served with its ETag
    current = Edition(name="current", files=(filename,))
    url = f"{SITE}{file_link(path=PATH, edition=current.name, filename=filename)}"
    served = Reply(status=200, headers={"content-type": XLSX, "etag": etag}, body=body)
    return Routes(
        replies={
            PAGE: [dataset_page(path=PATH, editions=[current, FROZEN])],
            url: [served],
        }
    )


def _first(*, tmp_path: Path) -> Routes:
    body = _workbook(tmp_path=tmp_path, added=False)
    return _routes(filename=FILENAME, body=body, etag=FIRST)


def _graph(*, tmp_path: Path) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    name = f"{FLIGHTS}.toml"
    (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _run(*, tmp_path: Path, routes: Routes, sleep: Sleeper) -> RunOutput:
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=Settings(
                env=Env.DEV,
                path_write=tmp_path / "space",
                path_read=(),
                min_free_bytes=HEADROOM,
            ),
            graph=_graph(tmp_path=tmp_path),
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            goldens=UNDECLARED,
            asked=EVERY_KEY,
            free_space=PLENTY,
        )


def _built(*, output: RunOutput) -> set[tuple[str, str]]:
    return {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    }


def _asked(*, routes: Routes) -> list[tuple[str, str]]:
    return [
        (seen.method, seen.at)
        for seen in routes.seen
        if not seen.at.endswith("robots.txt")
    ]


def test_a_run_finds_the_file_through_its_page_and_publishes_it(
    tmp_path: Path,
) -> None:
    routes = _first(tmp_path=tmp_path)
    sleep = sleeper()

    output = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(RAW, KEY), (FLIGHTS, KEY)}
    assert routes.downloads() == [PAGE, FILE]
    # robots.txt, the page and the file, each two seconds after the one before,
    # as the policy paces the ONS's site for every source
    assert sleep.waits == [timedelta(seconds=2)] * 2
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=FLIGHTS)[KEY] == read_golden(asset=FLIGHTS).content[KEY]


def test_a_page_that_links_to_the_same_file_is_only_asked(tmp_path: Path) -> None:
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(tmp_path=tmp_path), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _first(tmp_path=tmp_path)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.results == ()
    # The page for where the file is, then the file for its ETag
    assert _asked(routes=routes) == [("GET", PAGE), ("HEAD", FILE)]


def test_a_release_is_found_by_its_new_url_and_published(tmp_path: Path) -> None:
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(tmp_path=tmp_path), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=7))
    body = _workbook(tmp_path=tmp_path, added=True)
    routes = _routes(filename=RELEASED_FILENAME, body=body, etag=SECOND)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    # The raw key and the table built from it, two of a run's budget
    assert _built(output=again) == {(RAW, KEY), (FLIGHTS, KEY)}
    # The page and the file asked by the probe, then the page and the new file
    # fetched
    assert _asked(routes=routes) == [
        ("GET", PAGE),
        ("HEAD", RELEASED),
        ("GET", PAGE),
        ("GET", RELEASED),
    ]
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset=FLIGHTS)[KEY]
    assert published != read_golden(asset=FLIGHTS).content[KEY]
    days = store.scan_object(content=published).collect()["date"]
    assert str(days.max()) == "2019-01-11"


def test_a_file_replaced_under_its_name_is_found_by_its_etag(tmp_path: Path) -> None:
    # As a correction re-uploaded under the same name: the url stays, the
    # file's SHA-1, its ETag, does not
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(tmp_path=tmp_path), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    body = _workbook(tmp_path=tmp_path, added=True)
    routes = _routes(filename=FILENAME, body=body, etag=SECOND)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert _built(output=again) == {(RAW, KEY), (FLIGHTS, KEY)}
    assert routes.downloads() == [PAGE, PAGE, FILE]
