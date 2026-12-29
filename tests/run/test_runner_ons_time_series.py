import csv
import io
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from fryer.core.clock import FrozenClock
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
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

PRICES = "ons.consumer_price_inflation"
RAW = f"raw.{PRICES}"
KEY = "mm23"
FILE = (
    "https://www.ons.gov.uk/file?uri=/economy/inflationandpriceindices/datasets/"
    "consumerpriceindices/current/mm23.csv"
)
# After the fixture's release, so its release date is not in the future
AFTER = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
# As the ONS serves the file: its type, and an ETag that is the SHA-1 of it
SERVED = {"content-type": "text/csv;charset=utf-8"}
FIRST, SECOND = "a" * 40, "b" * 40


def _served(*, body: bytes, etag: str) -> Routes:
    # The one url a release replaces; robots.txt answers 404, as the ONS's does
    reply = Reply(status=200, headers={**SERVED, "etag": f'"{etag}"'}, body=body)
    return Routes(replies={FILE: [reply]})


def _graph(*, tmp_path: Path) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    name = f"{PRICES}.toml"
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


def _release() -> bytes:
    # The next release: a month more of every monthly series, the last series
    # dropped and another added in its place
    fixture = fixtures(asset=PRICES)[KEY]
    with fixture.open(encoding="utf-8", newline="") as file:
        rows = list(csv.reader(file))
    rows[0][-1], rows[1][-1] = "Synthetic CPI INDEX 02: ADDED 2015=100", "0A2H"
    rows[4] = [rows[4][0], *("16-12-2026" for _ in rows[4][1:])]
    rows.append(["2026 NOV", "140.4", "0.7", "", "", "57100.0", "141.0"])
    written = io.StringIO(newline="")
    csv.writer(written, quoting=csv.QUOTE_ALL, lineterminator="\n").writerows(rows)
    return written.getvalue().encode("utf-8")


def _built(*, output: RunOutput) -> set[tuple[str, str]]:
    return {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    }


def test_a_new_release_is_found_by_its_etag_and_published(tmp_path: Path) -> None:
    sleep = Sleeper(clock=FrozenClock(at=AFTER))
    fixture = fixtures(asset=PRICES)[KEY].read_bytes()
    first = _run(
        tmp_path=tmp_path, routes=_served(body=fixture, etag=FIRST), sleep=sleep
    )
    sleep.clock.advance(by=timedelta(days=1))
    routes = _served(body=_release(), etag=SECOND)

    second = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert first.run.outcome == second.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=second) == {(RAW, KEY), (PRICES, KEY)}
    # Asked after with a HEAD, then fetched again, at the url it always had
    assert [(seen.method, seen.at) for seen in routes.seen if seen.at == FILE] == [
        ("HEAD", FILE),
        ("GET", FILE),
    ]
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset=PRICES)[KEY]
    assert published != read_golden(asset=PRICES).content[KEY]
    values = store.scan_object(content=published).collect()
    assert {"0A2H", "0A2B"} <= set(values["series_id"])
    assert "0A2G" not in set(values["series_id"])
    assert values.filter(series_id="0A2B", period="2026-11")["value"].to_list() == [
        140.4
    ]


def test_a_release_not_yet_replaced_is_only_asked_after(tmp_path: Path) -> None:
    sleep = Sleeper(clock=FrozenClock(at=AFTER))
    fixture = fixtures(asset=PRICES)[KEY].read_bytes()
    _run(tmp_path=tmp_path, routes=_served(body=fixture, etag=FIRST), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _served(body=fixture, etag=FIRST)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.results == ()
    assert routes.downloads() == []
    # In each run, robots.txt, then the file two seconds after it, as the
    # policy paces the ONS's site for every source
    assert sleep.waits == [timedelta(seconds=2)] * 2
