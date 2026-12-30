import json
from datetime import date, timedelta
from typing import TYPE_CHECKING

from fryer.core.declaration import ListedKeys, PageListing
from fryer.core.graph import Graph, load_graph
from fryer.core.keys import ALL_KEY
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.fetch.wordpress_pages import children_asked, pages_asked
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import (
    DATASETS,
    EXAMPLES,
    LISTING,
    declaration,
    fixtures,
    listing_offered,
    read_golden,
)
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Key
    from fryer.run.output import RunOutput

VTE = "nhs_england.vte_risk_assessment"
RAW = f"raw.{VTE}"
LATEST = "derived.vte_risk_assessment_latest"
UPLOADS = "https://www.england.nhs.uk/statistics/wp-content/uploads/sites/2"
# The year pages, asked for their ids alone; the example's listing is the
# second request's answer, their children
YEARS = json.dumps([{"id": 119215}, {"id": 112741}, {"id": 108901}]).encode()
BYTES = {"content-type": "application/octet-stream"}
JSON = {"content-type": "application/json"}
# A revision of 2026-27's first quarter, as NHS England's next is due, on a
# page of its own beside the page it supersedes
REVISED = "2026-Q2-revised-2027-02-11"
REVISION = f"{UPLOADS}/2027/02/VTE-Risk-Assessment-2026-27-Quarter-1-revised.csv"
APRIL = date(2026, 4, 1)


def _graph(*, tmp_path: Path) -> Graph:
    # VTE and the table of its quarters as published last, so no other source
    # is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    for asset in (VTE, LATEST):
        name = f"{asset}.toml"
        (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _keys() -> ListedKeys:
    keys = declaration(asset=VTE).keys
    assert isinstance(keys, ListedKeys)
    return keys


def _listing() -> PageListing:
    listing = _keys().listing
    assert isinstance(listing, PageListing)
    return listing


def _pages() -> list[dict[str, object]]:
    return json.loads((EXAMPLES / VTE / LISTING).read_text(encoding="utf-8"))


def _revised_pages() -> list[dict[str, object]]:
    # The example's pages and one more, 2026-27's second quarter's page made
    # to link to the revision
    pages = _pages()
    html = json.dumps(pages[0]["content"])
    html = html.replace(
        "2026/12/VTE-Risk-Assessment-2026-27-Quarter-2-fixture.csv",
        "2027/02/VTE-Risk-Assessment-2026-27-Quarter-1-revised.csv",
    ).replace(
        "VTE risk assessment 2026-27: Quarter 2 (CSV, 133KB)",
        "VTE risk assessment 2026-27: Quarter 1 (revised 2027-02-11) (CSV, 150KB)",
    )
    revised = {
        "date_gmt": "2027-02-11T09:30:05",
        "link": str(pages[0]["link"]).replace("/q2/", "/q1-revised/"),
        "content": json.loads(html),
    }
    return [revised, *pages]


def _revision() -> bytes:
    # 2026-Q2's first file with the largest provider's April admissions revised
    first = fixtures(asset=VTE)["2026-Q2"].read_bytes()
    assert first.count(b",34212,") == 1
    return first.replace(b",34212,", b",34300,")


def _files() -> dict[str, bytes]:
    # Each fixture at the url the example's listing links it at
    source = declaration(asset=VTE).source
    assert source is not None
    every = fixtures(asset=VTE)
    offered = listing_offered(text=json.dumps(_pages()), source=source, keys=_keys())
    return {url: every[key].read_bytes() for key, url in offered.items()}


def _routes(*, pages: list[dict[str, object]], files: dict[str, bytes]) -> Routes:
    listing = _listing()
    replies = {
        pages_asked(listing=listing): [Reply(status=200, headers=JSON, body=YEARS)],
        children_asked(text=YEARS.decode(), listing=listing): [
            Reply(status=200, headers=JSON, body=json.dumps(pages).encode())
        ],
    }
    for url, body in files.items():
        marked = {**BYTES, "etag": f'"{len(body)}"'}
        replies[url] = [Reply(status=200, headers=marked, body=body)]
    return Routes(replies=replies)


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


def _built(*, output: RunOutput) -> set[tuple[str, Key]]:
    return {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    }


def test_a_run_keeps_every_file_of_a_quarter_and_the_latest_of_each(
    tmp_path: Path,
) -> None:
    routes = _routes(pages=_pages(), files=_files())

    output = _run(tmp_path=tmp_path, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.SUCCEEDED
    keys = list(fixtures(asset=VTE))
    assert _built(output=output) == {
        *((RAW, key) for key in keys),
        *((VTE, key) for key in keys),
        (LATEST, ALL_KEY),
    }
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=VTE) == read_golden(asset=VTE).content
    assert store.resolve(asset=LATEST) == read_golden(asset=LATEST).content


def test_a_revision_is_a_new_key_and_the_quarter_held_is_not_fetched_again(
    tmp_path: Path,
) -> None:
    # As 2026-27's first two quarters will be revised, about February 2027
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_routes(pages=_pages(), files=_files()), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(pages=_revised_pages(), files={**_files(), REVISION: _revision()})

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=again) == {(RAW, REVISED), (VTE, REVISED), (LATEST, ALL_KEY)}
    # The listing's two requests, then the revision alone: each file held is
    # only asked after
    listing = _listing()
    assert routes.downloads() == [
        pages_asked(listing=listing),
        children_asked(text=YEARS.decode(), listing=listing),
        REVISION,
    ]
    store = DiskStore(location=tmp_path / "space")
    held = store.resolve(asset=VTE)
    assert {key: held[key] for key in read_golden(asset=VTE).content} == (
        read_golden(asset=VTE).content
    )
    latest = store.scan_object(content=store.resolve(asset=LATEST)[ALL_KEY])
    april = latest.filter(org_code="0A1", month=APRIL).collect()
    assert april.select("total_admissions", "revised_on").rows() == [
        (34300, date(2027, 2, 11))
    ]
