import json
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.core.clock import FrozenClock
from fryer.core.declaration import RAW_PREFIX
from fryer.core.graph import load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.fetch.ukhsa_paged import PER_PAGE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    DATASETS,
    declared_source,
    fixtures,
    read_golden,
)
from tests.examples.test_ukhsa import HOSPITAL, KEYS
from tests.fetch.local import Reply, Routes, Sleeper, at, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.run.output import RunOutput

METRICS = dict(KEYS)


def _graph(*, tmp_path: Path) -> Graph:
    # The UKHSA's alone, so a run asks no other source
    folder = tmp_path / "datasets"
    folder.mkdir()
    for asset in METRICS:
        name = f"{asset}.toml"
        (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _page_url(*, asset: str, key: str) -> str:
    series = at(source=declared_source(asset=asset), key=key).url
    return f"{series}?format=json&page_size={PER_PAGE}&page=1"


def _routes(*, revised: str | None = None) -> Routes:
    # Each fixture served as the API serves it, one page of every record; the
    # first record of one metric revised, if it is named
    replies: dict[str, list[Reply]] = {}
    for asset, key in METRICS.items():
        page = json.loads(fixtures(asset=asset)[key].read_bytes())
        if asset == revised:
            page["results"][0]["metric_value"] += 0.01
        body = json.dumps(page, separators=(",", ":")).encode()
        replies[_page_url(asset=asset, key=key)] = [
            Reply(status=200, headers={"content-type": "application/json"}, body=body)
        ]
    return Routes(replies=replies)


def _sleeper() -> Sleeper:
    # After every week of the fixtures, as a run is after the weeks it fetches
    return Sleeper(clock=FrozenClock(at=AFTER_EVERY_KEY))


def _run(*, tmp_path: Path, graph: Graph, routes: Routes, sleep: Sleeper) -> RunOutput:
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
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            goldens=UNDECLARED,
            asked=EVERY_KEY,
            free_space=PLENTY,
        )


def _seen(*, tmp_path: Path) -> dict[str, str]:
    store = DiskStore(location=tmp_path / "space")
    return {asset: store.resolve(asset=asset)[key] for asset, key in METRICS.items()}


def _goldens() -> dict[str, str]:
    return {
        asset: read_golden(asset=asset).content[key] for asset, key in METRICS.items()
    }


def test_a_run_pages_each_metric_and_publishes_its_series(tmp_path: Path) -> None:
    output = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path),
        routes=_routes(),
        sleep=_sleeper(),
    )

    assert output.run.outcome == RunOutcome.SUCCEEDED
    built = {
        result.asset: result.content_hash
        for result in output.results
        if isinstance(result, Built) and result.asset in METRICS
    }
    assert built == _goldens()


def test_a_series_is_paged_again_each_run_and_unchanged_publishes_nothing(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path)
    sleep = _sleeper()
    first = _run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes()

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    # Nothing tells a revised series, so every page is asked for again, and
    # nothing else, as a probe asks nothing
    assert sorted(routes.downloads()) == sorted(
        _page_url(asset=asset, key=key) for asset, key in METRICS.items()
    )
    # The same bytes again, so no table is built again
    assert again.results == tuple(
        result for result in first.results if result.asset.startswith(RAW_PREFIX)
    )
    assert _seen(tmp_path=tmp_path) == _goldens()


def test_a_series_revised_since_is_published_again(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path)
    sleep = _sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))

    again = _run(
        tmp_path=tmp_path, graph=graph, routes=_routes(revised=HOSPITAL), sleep=sleep
    )

    assert again.run.outcome == RunOutcome.SUCCEEDED
    seen = _seen(tmp_path=tmp_path)
    goldens = _goldens()
    assert seen[HOSPITAL] != goldens[HOSPITAL]
    assert {asset: seen[asset] for asset in METRICS if asset != HOSPITAL} == {
        asset: goldens[asset] for asset in METRICS if asset != HOSPITAL
    }
