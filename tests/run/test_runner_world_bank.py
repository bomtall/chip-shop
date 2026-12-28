import json
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.fetch.world_bank_paged import PER_PAGE, PROBED
from fryer.run.output import Built
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import fixtures, read_golden
from tests.examples.test_world_bank import KEYS
from tests.fetch.local import Reply, Routes, sleeper
from tests.run.indicators import indicator_run, source_graph

if TYPE_CHECKING:
    from pathlib import Path


# 16.5a's three, as tests.examples.test_world_bank holds every World Bank
# declaration alike but for its own indicator, so a run of these shows how
# each runs; a name that is not an example fails at once
RUN = ("world_bank.gdp_growth", "world_bank.life_expectancy", "world_bank.population")
INDICATORS = {asset: dict(KEYS)[asset] for asset in RUN}
ASKED = "https://api.worldbank.org/v2/country/all/indicator/{key}?format=json"
LATER = "2026-12-17"


def _served(*, page: object) -> Reply:
    body = json.dumps(page, separators=(",", ":")).encode()
    headers = {"content-type": "application/json;charset=utf-8"}
    return Reply(status=200, headers=headers, body=body)


def _page_url(*, key: str, per_page: int) -> str:
    return f"{ASKED.replace('{key}', key)}&per_page={per_page}&page=1"


def _routes(*, updated: str | None = None) -> Routes:
    # Each fixture served as the API serves it, one page of every record, and
    # the page of one record a probe asks for; updated since, if a day is given
    replies: dict[str, list[Reply]] = {}
    for asset, key in INDICATORS.items():
        metadata, records = json.loads(fixtures(asset=asset)[key].read_bytes())
        if updated is not None:
            metadata["lastupdated"] = updated
        replies[_page_url(key=key, per_page=PER_PAGE)] = [
            _served(page=[metadata, records])
        ]
        probed = {**metadata, "pages": metadata["total"], "per_page": PROBED}
        replies[_page_url(key=key, per_page=PROBED)] = [
            _served(page=[probed, records[:PROBED]])
        ]
    return Routes(replies=replies)


def test_a_run_pages_each_indicator_and_publishes_its_series(tmp_path: Path) -> None:
    output = indicator_run(
        tmp_path=tmp_path,
        graph=source_graph(tmp_path=tmp_path, assets=INDICATORS),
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
    published = store.resolve(asset="world_bank.population")["SP.POP.TOTL"]
    population = store.scan_object(content=published).collect()
    assert population.height == len(population.unique(["economy_code", "year"]))


def test_a_source_not_updated_since_is_asked_only_its_first_record(
    tmp_path: Path,
) -> None:
    graph = source_graph(tmp_path=tmp_path, assets=INDICATORS)
    sleep = sleeper()
    indicator_run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes()

    again = indicator_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.results == ()
    assert sorted(routes.downloads()) == sorted(
        _page_url(key=key, per_page=PROBED) for key in INDICATORS.values()
    )


def test_a_source_updated_since_is_paged_again(tmp_path: Path) -> None:
    graph = source_graph(tmp_path=tmp_path, assets=INDICATORS)
    sleep = sleeper()
    indicator_run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(updated=LATER)

    again = indicator_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    assert set(routes.downloads()) == {
        _page_url(key=key, per_page=per_page)
        for key in INDICATORS.values()
        for per_page in (PROBED, PER_PAGE)
    }
    # The same records, though the pages they came in say a later day
    store = DiskStore(location=tmp_path / "space")
    assert {
        asset: store.resolve(asset=asset)[key] for asset, key in INDICATORS.items()
    } == {
        asset: read_golden(asset=asset).content[key]
        for asset, key in INDICATORS.items()
    }
