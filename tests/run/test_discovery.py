from typing import TYPE_CHECKING

from fryer.core.graph import Graph, load_graph
from fryer.core.ids import ContentHash
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.discovery import Listed, discovered_keys, list_keys
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    FetchRow,
    RunOutcome,
    StepAction,
    StepOutcome,
    StepRow,
)
from tests.examples.golden import (
    DATASETS,
    EXAMPLES,
    LISTING,
    build,
    fixtures,
    read_golden,
)
from tests.examples.zipped import zip_folder
from tests.fetch.local import (
    CSV,
    NOT_FOUND,
    START,
    Reply,
    Routes,
    mock_transport,
    sleeper,
)
from tests.run.test_runner import _built, _ledger, _run, _store

if TYPE_CHECKING:
    from pathlib import Path

COLLISIONS = "dft.road_collisions"
RAW = f"raw.{COLLISIONS}"
PAGE = "https://www.gov.uk/api/content/government/statistical-data-sets/road-safety-open-data"
DATA = "https://data.dft.gov.uk/road-accidents-safety-data/dft-road-casualty-statistics-collision-{key}.csv"
JSON = "application/json"
# How NHS England serves a file of text
OCTETS = "application/octet-stream"
LISTED = (EXAMPLES / COLLISIONS / LISTING).read_bytes()
FIXTURES = fixtures(asset=COLLISIONS)


def _graph(*, tmp_path: Path, asset: str) -> Graph:
    # One dataset alone, as the repo declares it
    folder = tmp_path / "datasets"
    folder.mkdir()
    name = f"{asset}.toml"
    (folder / name).write_text((DATASETS / name).read_text(encoding="utf-8"))
    return load_graph(directory=folder)


def _page(*, body: bytes) -> Reply:
    return Reply(status=200, headers={"content-type": JSON}, body=body)


def _routes(*, pages: list[Reply], files: dict[str, bytes]) -> Routes:
    served = {
        DATA.replace("{key}", key): [
            Reply(status=200, headers={"content-type": CSV}, body=data)
        ]
        for key, data in files.items()
    }
    return Routes(replies={PAGE: pages, **served})


def _listed(*, tmp_path: Path, routes: Routes) -> tuple[Listed, ...]:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return list_keys(
            graph=_graph(tmp_path=tmp_path, asset=COLLISIONS),
            client=client,
            clock=sleep.clock,
            into=tmp_path,
        )


def _listing_steps(*, tmp_path: Path) -> list[StepRow]:
    # A listing is probed as a step of its asset; the probe of the files
    # readers see is a step of the whole run
    return [
        step
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.action == StepAction.PROBE and step.asset is not None
    ]


def test_a_listing_is_probed_for_what_it_offers(tmp_path: Path) -> None:
    routes = _routes(pages=[_page(body=LISTED)], files={})

    listed = _listed(tmp_path=tmp_path, routes=routes)

    assert [(each.asset, each.offered, each.error) for each in listed] == [
        (RAW, {key: DATA.replace("{key}", key) for key in ("2024", "2025")}, None)
    ]
    assert START <= listed[0].started_at <= listed[0].ended_at
    assert routes.places()[-1] == PAGE


def test_a_listing_that_fails_is_a_failed_probe(tmp_path: Path) -> None:
    listed = _listed(tmp_path=tmp_path, routes=_routes(pages=[NOT_FOUND], files={}))

    assert [(each.offered, each.error) for each in listed] == [
        ({}, f"{PAGE} answered 404")
    ]


def test_a_listing_that_does_not_decode_is_a_failed_probe(tmp_path: Path) -> None:
    # Marked compressed, though asked not to be, and not even that properly
    page = Reply(
        status=200,
        headers={"content-type": JSON, "content-encoding": "gzip"},
        body=LISTED,
    )

    listed = _listed(tmp_path=tmp_path, routes=_routes(pages=[page], files={}))

    [(offered, error)] = [(each.offered, each.error) for each in listed]
    assert offered == {}
    assert error is not None
    assert "decompressing" in error


def test_the_keys_readers_see_stay_expected_whatever_is_offered(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, asset=COLLISIONS)
    content = ContentHash(read_golden(asset=COLLISIONS).content["2024"])
    seen = {
        KeyRef(asset=RAW, key="2021"): content,
        KeyRef(asset=COLLISIONS, key="2022"): content,
    }
    listing = Listed(
        asset=RAW,
        started_at=START,
        ended_at=START,
        offered={"2025": DATA.replace("{key}", "2025")},
        error=None,
    )

    assert discovered_keys(graph=graph, listed=(listing,), snapshot=seen) == {
        RAW: {"2021", "2025"}
    }
    # A plan asks no source, so it has what readers see alone
    assert discovered_keys(graph=graph, listed=(), snapshot=seen) == {RAW: {"2021"}}


def test_a_run_fetches_what_the_listing_offers_and_finds_a_new_year(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, asset=COLLISIONS)
    files = {key: path.read_bytes() for key, path in FIXTURES.items()}
    link = DATA.replace("{key}", "2025")
    later = LISTED.decode().replace(link, f"{link} {DATA.replace('{key}', '2026')}")
    routes = _routes(
        pages=[_page(body=LISTED), _page(body=later.encode())],
        files={**files, "2026": files["2025"]},
    )
    sleep = sleeper()

    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert first.run.outcome == second.run.outcome == RunOutcome.SUCCEEDED
    assert set(_built(output=first)) == {
        (asset, key) for asset in (RAW, COLLISIONS) for key in ("2024", "2025")
    }
    # The new year alone, found without a change to code or config
    assert set(_built(output=second)) == {(RAW, "2026"), (COLLISIONS, "2026")}
    assert dict(_store(tmp_path=tmp_path).resolve(asset=COLLISIONS)) == {
        **read_golden(asset=COLLISIONS).content,
        "2026": read_golden(asset=COLLISIONS).content["2025"],
    }
    assert [step.outcome for step in _listing_steps(tmp_path=tmp_path)] == [
        StepOutcome.SUCCEEDED,
        StepOutcome.SUCCEEDED,
    ]


def test_a_run_whose_listing_fails_keeps_its_keys_and_fails(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, asset=COLLISIONS)
    files = {key: path.read_bytes() for key, path in FIXTURES.items()}
    routes = _routes(pages=[_page(body=LISTED), NOT_FOUND], files=files)
    sleep = sleeper()

    _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    failed = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert failed.run.outcome == RunOutcome.FAILED
    # Nothing to do: what readers see is still expected, and current
    assert failed.results == ()
    assert set(_store(tmp_path=tmp_path).resolve(asset=COLLISIONS)) == set(FIXTURES)
    last = _listing_steps(tmp_path=tmp_path)[-1]
    assert (last.run, last.asset, last.key) == (failed.run.run, RAW, None)
    assert (last.outcome, last.error) == (StepOutcome.FAILED, f"{PAGE} answered 404")


POSTCODES = "ons.postcode_directory"
RAW_POSTCODES = f"raw.{POSTCODES}"
SEARCH = (
    "https://www.arcgis.com/sharing/rest/search?q=title%3A%22ONS+Postcode+Directory"
    "%22+AND+type%3A%22CSV+Collection%22+AND+owner%3AONSGeography_data&f=json"
    "&sortField=modified&sortOrder=desc&num=100"
)
ITEMS = "https://www.arcgis.com/sharing/rest/content/items/"
# Each release of the example's listing, at its invented item
RELEASES = {
    "2025-08": f"{ITEMS}00000000000000000000000000002508/data",
    "2026-05": f"{ITEMS}00000000000000000000000000002605/data",
    "2026-08": f"{ITEMS}00000000000000000000000000002608/data",
    "2026-11": f"{ITEMS}00000000000000000000000000002611/data",
}


def _postcode_routes(*, searches: list[Reply], tmp_path: Path) -> Routes:
    served = {
        RELEASES[key]: [
            Reply(
                status=200,
                headers={"content-type": "application/zip"},
                body=zip_folder(folder=folder, to=tmp_path / f"{key}.zip").read_bytes(),
            )
        ]
        for key, folder in fixtures(asset=POSTCODES).items()
    }
    return Routes(replies={SEARCH: searches, **served})


def test_a_key_is_fetched_from_the_url_its_listing_gave_and_asked_after_there(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, asset=POSTCODES)
    search = _page(body=(EXAMPLES / POSTCODES / LISTING).read_bytes())
    # The second search fails, so each key readers see is asked after where it
    # was fetched from, as no listing says where it is now
    routes = _postcode_routes(searches=[search, NOT_FOUND], tmp_path=tmp_path)
    sleep = sleeper()

    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert first.run.outcome == RunOutcome.SUCCEEDED
    assert set(_built(output=first)) == {
        (asset, key) for key in RELEASES for asset in (RAW_POSTCODES, POSTCODES)
    }
    fetched = _ledger(tmp_path=tmp_path).read(row_type=FetchRow)
    assert {(each.key, each.url) for each in fetched} == set(RELEASES.items())
    assert dict(_store(tmp_path=tmp_path).resolve(asset=POSTCODES)) == dict(
        read_golden(asset=POSTCODES).content
    )
    assert second.run.outcome == RunOutcome.FAILED
    assert second.results == ()
    asked = routes.seen[-len(RELEASES) - 1 :]
    assert asked[0].method == "GET"
    assert asked[0].at == SEARCH
    assert {(seen.method, seen.at) for seen in asked[1:]} == {
        ("HEAD", url) for url in RELEASES.values()
    }


OPERATIONS = "nhs_england.cancelled_elective_operations"
RAW_OPERATIONS = f"raw.{OPERATIONS}"
# As asked, with as many pages as WordPress gives at once, which the declared
# url leaves out
PAGES = (
    "https://www.england.nhs.uk/statistics/wp-json/wp/v2/pages?parent=39673"
    "&_fields=link,content&per_page=100"
)
UPLOADS = "https://www.england.nhs.uk/statistics/wp-content/uploads/sites/2"
EXTRACTS = {
    "2024": f"{UPLOADS}/2025/05/QMCO-Annual-CSV-Q4-2024-25-fixture.csv",
    "2025": f"{UPLOADS}/2026/05/QMCO-Annual-CSV-Q4-2025-26-fixture.csv",
    "2026": f"{UPLOADS}/2026/11/QMCO-Annual-CSV-Q2-2026-27-fixture.csv",
}
# 2026-27's file after its third quarter, uploaded under a new name, its link
# replacing the old
THIRD_QUARTER = f"{UPLOADS}/2027/02/QMCO-Annual-CSV-Q3-2026-27-fixture.csv"
DECEMBER = (
    '"2026 - 27","DECEMBER","0Y1","FIXTURE NORTH COMMISSIONING REGION","0A1",'
    '"FIXTURE GENERAL HOSPITALS NHS FOUNDATION TRUST",531,102\r\n'
)


def _extract(*, data: bytes, etag: str) -> Reply:
    return Reply(status=200, headers={"content-type": OCTETS, "etag": etag}, body=data)


def test_pages_give_each_key_its_file_and_a_new_file_is_taken_up(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, asset=OPERATIONS)
    listed = (EXAMPLES / OPERATIONS / LISTING).read_bytes()
    assert EXTRACTS["2026"].encode() in listed
    moved = listed.replace(EXTRACTS["2026"].encode(), THIRD_QUARTER.encode(), 1)
    files = {key: path.read_bytes() for key, path in fixtures(asset=OPERATIONS).items()}
    later = files["2026"] + DECEMBER.encode()
    routes = Routes(
        replies={
            PAGES: [_page(body=listed), _page(body=moved)],
            **{
                EXTRACTS[key]: [_extract(data=data, etag=f'"{key}"')]
                for key, data in files.items()
            },
            THIRD_QUARTER: [_extract(data=later, etag='"2026-q3"')],
        }
    )
    sleep = sleeper()

    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert first.run.outcome == second.run.outcome == RunOutcome.SUCCEEDED
    assert set(_built(output=first)) == {
        (asset, key) for asset in (RAW_OPERATIONS, OPERATIONS) for key in EXTRACTS
    }
    # The year whose file moved alone, fetched where its link now goes, with
    # no change to code or config; the years unchanged are only asked after
    assert set(_built(output=second)) == {
        (RAW_OPERATIONS, "2026"),
        (OPERATIONS, "2026"),
    }
    fetched = _ledger(tmp_path=tmp_path).read(row_type=FetchRow)
    assert [(each.key, each.url) for each in fetched][-1] == ("2026", THIRD_QUARTER)
    path = tmp_path / "third_quarter.csv"
    path.write_bytes(later)
    published = dict(_store(tmp_path=tmp_path).resolve(asset=OPERATIONS))
    assert published == {
        **read_golden(asset=OPERATIONS).content,
        "2026": build(
            asset=OPERATIONS, key="2026", raw=path, location=tmp_path / "built"
        ),
    }


FOLLOW_UP = "nhs_england.patient_initiated_follow_up"
RAW_FOLLOW_UP = f"raw.{FOLLOW_UP}"
# As asked, with as many pages as WordPress gives at once, which the declared
# url leaves out
FOLLOW_UP_PAGE = (
    "https://www.england.nhs.uk/statistics/wp-json/wp/v2/pages?include=107763"
    "&_fields=link,content&per_page=100"
)
EXTRACT = (
    f"{UPLOADS}/2026/12/PIFU-Activity-by-month-and-provider-data-extract-fixture.csv"
)
# The next upload of the whole series, a month longer, under the same name in
# the folder of the month it went up, its link replacing the last
NEXT_EXTRACT = (
    f"{UPLOADS}/2027/01/PIFU-Activity-by-month-and-provider-data-extract-fixture.csv"
)
NOVEMBER = (
    "0A1,Fixture General Hospitals NHS Foundation Trust,Fixture North,0Y1,Acute,"
    "01/11/2026,9702\r\n"
)


def test_a_series_is_fetched_from_its_newest_file_and_again_from_its_next(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, asset=FOLLOW_UP)
    listed = (EXAMPLES / FOLLOW_UP / LISTING).read_bytes()
    assert EXTRACT.encode() in listed
    moved = listed.replace(EXTRACT.encode(), NEXT_EXTRACT.encode(), 1)
    data = fixtures(asset=FOLLOW_UP)["all"].read_bytes()
    later = data + NOVEMBER.encode()
    routes = Routes(
        replies={
            FOLLOW_UP_PAGE: [_page(body=listed), _page(body=moved)],
            EXTRACT: [_extract(data=data, etag='"2026-12"')],
            NEXT_EXTRACT: [_extract(data=later, etag='"2027-01"')],
        }
    )
    sleep = sleeper()

    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    asked = len(routes.seen)
    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert first.run.outcome == second.run.outcome == RunOutcome.SUCCEEDED
    # The one key each time, the second from the new upload, found without a
    # change to code or config; the old file is not asked after again
    keys = {(RAW_FOLLOW_UP, "all"), (FOLLOW_UP, "all")}
    assert set(_built(output=first)) == set(_built(output=second)) == keys
    fetched = _ledger(tmp_path=tmp_path).read(row_type=FetchRow)
    assert [(each.key, each.url) for each in fetched] == [
        ("all", EXTRACT),
        ("all", NEXT_EXTRACT),
    ]
    assert EXTRACT not in routes.places()[asked:]
    path = tmp_path / "next.csv"
    path.write_bytes(later)
    assert dict(_store(tmp_path=tmp_path).resolve(asset=FOLLOW_UP)) == {
        "all": build(asset=FOLLOW_UP, key="all", raw=path, location=tmp_path / "built")
    }
    assert [step.outcome for step in _listing_steps(tmp_path=tmp_path)] == [
        StepOutcome.SUCCEEDED,
        StepOutcome.SUCCEEDED,
    ]


def test_the_one_key_of_a_series_is_declared_not_discovered(tmp_path: Path) -> None:
    # Whatever its listing offered, so no discovered keys are given for it
    graph = _graph(tmp_path=tmp_path, asset=FOLLOW_UP)
    listing = Listed(
        asset=RAW_FOLLOW_UP,
        started_at=START,
        ended_at=START,
        offered={"all": EXTRACT},
        error=None,
    )

    assert discovered_keys(graph=graph, listed=(listing,), snapshot={}) == {}
