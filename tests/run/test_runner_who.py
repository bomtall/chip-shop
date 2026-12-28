import json
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from fryer.fetch.gho_odata import NEWEST, WHOLE
from fryer.run.output import Built
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import fixtures, read_golden
from tests.examples.test_who import KEYS
from tests.fetch.local import Reply, Routes, sleeper
from tests.run.indicators import indicator_run, source_graph

if TYPE_CHECKING:
    from pathlib import Path


INDICATORS = dict(KEYS)
API = "https://ghoapi.azureedge.net/api"
# Later than any record of any fixture is dated
LATER = "2026-12-20T09:30:00.5+01:00"
SERVED_AS = "application/json; odata.metadata=minimal; odata.streaming=true"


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


def test_a_run_fetches_each_indicator_and_publishes_its_series(tmp_path: Path) -> None:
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
    published = store.resolve(asset="who.life_expectancy")["WHOSIS_000001"]
    years = store.scan_object(content=published).collect()
    assert years.height == len(
        years.unique(["location_type", "location_code", "year", "dim1_code"])
    )


def test_an_indicator_dated_no_later_since_is_asked_only_its_newest_date(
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
        f"{API}/{key}?{NEWEST}" for key in INDICATORS.values()
    )


def test_an_indicator_with_a_record_dated_later_is_fetched_again(
    tmp_path: Path,
) -> None:
    graph = source_graph(tmp_path=tmp_path, assets=INDICATORS)
    sleep = sleeper()
    indicator_run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(dated=LATER)

    again = indicator_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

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
