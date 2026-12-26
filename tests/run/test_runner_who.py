import json
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from fryer.core.graph import load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.gho_odata import NEWEST, WHOLE
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.examples.test_who import KEYS
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.run.output import RunOutput

INDICATORS = dict(KEYS)
API = "https://ghoapi.azureedge.net/api"
# Later than any record of any fixture is dated
LATER = "2026-12-20T09:30:00.5+01:00"
SERVED_AS = "application/json; odata.metadata=minimal; odata.streaming=true"


def _graph(*, tmp_path: Path) -> Graph:
    # WHO's alone, so a run asks no other source
    folder = tmp_path / "datasets"
    folder.mkdir()
    for asset in INDICATORS:
        name = f"{asset}.toml"
        (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _served(*, body: bytes) -> Reply:
    headers = {"content-type": f"{SERVED_AS}; charset=utf-8"}
    return Reply(status=200, headers=headers, body=body)


def _newest(*, answer: dict[str, list[dict[str, str]]]) -> str:
    return max(
        (record["Date"] for record in answer["value"]), key=datetime.fromisoformat
    )


def _routes(*, dated: str | None = None) -> Routes:
    # Each fixture served as the API serves it, and the newest date a probe
    # asks for; with one record dated later since, if a time is given
    replies: dict[str, list[Reply]] = {}
    for asset, key in INDICATORS.items():
        body = fixtures(asset=asset)[key].read_bytes().removesuffix(b"\n")
        answer = json.loads(body)
        if dated is not None:
            answer["value"][0]["Date"] = dated
            body = json.dumps(answer, separators=(",", ":")).encode()
        replies[f"{API}/{key}?{WHOLE}"] = [_served(body=body)]
        newest = {
            "@odata.context": f"{API}/$metadata#{key}(Date)",
            "value": [{"Date": _newest(answer=answer)}],
        }
        replies[f"{API}/{key}?{NEWEST}"] = [
            _served(body=json.dumps(newest, separators=(",", ":")).encode())
        ]
    return Routes(replies=replies)


def _run(*, tmp_path: Path, graph: Graph, routes: Routes, sleep: Sleeper) -> RunOutput:
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=Settings(env=Env.DEV, path_write=tmp_path / "space", path_read=()),
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            goldens=UNDECLARED,
            asked=EVERY_KEY,
        )


def test_a_run_fetches_each_indicator_and_publishes_its_series(tmp_path: Path) -> None:
    output = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path),
        routes=_routes(),
        sleep=sleeper(),
    )

    assert output.run.outcome == RunOutcome.SUCCEEDED
    built = {
        result.asset: result.content_hash
        for result in output.results
        if isinstance(result, Built) and result.asset in INDICATORS
    }
    assert built == {
        asset: read_golden(asset=asset).content[key]
        for asset, key in INDICATORS.items()
    }
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset="who.life_expectancy")["WHOSIS_000001"]
    years = store.scan_object(content=published).collect()
    assert years.height == len(
        years.unique(["location_type", "location_code", "year", "dim1_code"])
    )


def test_an_indicator_dated_no_later_since_is_asked_only_its_newest_date(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path)
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes()

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.results == ()
    assert sorted(routes.downloads()) == sorted(
        f"{API}/{key}?{NEWEST}" for key in INDICATORS.values()
    )


def test_an_indicator_with_a_record_dated_later_is_fetched_again(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path)
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(dated=LATER)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    assert set(routes.downloads()) == {
        f"{API}/{key}?{asked}"
        for key in INDICATORS.values()
        for asked in (NEWEST, WHOLE)
    }
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset="who.life_expectancy")["WHOSIS_000001"]
    assert (
        published != read_golden(asset="who.life_expectancy").content["WHOSIS_000001"]
    )
    assert LATER in set(store.scan_object(content=published).collect()["dated"])
