from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.clean.sdmx_grouped import NO_GROUP
from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built, Failed
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.examples.zipped import zip_folder
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.run.output import RunOutput

RATES = "bis.effective_exchange_rates"
RAW = f"raw.{RATES}"
KEY = "all"
URL = "https://data.bis.org/static/bulk/WS_EER_csv_flat.zip"
GOLDEN = read_golden(asset=RATES).content
# As BIS serves a file: as a zip, with a weak ETag that a revision changes
SERVED = {"content-type": "application/zip"}
FIRST, SECOND = 'W/"1f-first"', 'W/"2f-second"'
# The last month of Fixtureland's broad nominal rate, and the month a revision
# adds after it
LAST, NEXT = ",2026-11,100.4,", ",2026-12,100.9,"


def _graph(*, tmp_path: Path) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    name = f"{RATES}.toml"
    (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _member() -> Path:
    (fixture,) = fixtures(asset=RATES)[KEY].iterdir()
    return fixture


def _lines() -> list[str]:
    return _member().read_text(encoding="utf-8").splitlines(keepends=True)


def _archive(*, tmp_path: Path, lines: Sequence[str]) -> bytes:
    # The member's lines zipped as BIS serves them
    folder = tmp_path / "member"
    folder.mkdir(exist_ok=True)
    (folder / _member().name).write_text("".join(lines), encoding="utf-8")
    return zip_folder(folder=folder, to=tmp_path / "served.zip").read_bytes()


def _revised() -> list[str]:
    # The fixture as a revision leaves it: a month more of one series, written
    # after the month before
    lines = _lines()
    (last,) = [index for index, line in enumerate(lines) if LAST in line]
    lines.insert(last + 1, lines[last].replace(LAST, NEXT))
    return lines


def _served(*, archive: bytes, etag: str) -> Routes:
    reply = Reply(status=200, headers={**SERVED, "etag": etag}, body=archive)
    return Routes(replies={URL: [reply]})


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
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
        )


def _first(*, tmp_path: Path, sleep: Sleeper) -> None:
    # A run on the fixture, then a day on, so the next run asks after it
    archive = _archive(tmp_path=tmp_path, lines=_lines())
    _run(tmp_path=tmp_path, routes=_served(archive=archive, etag=FIRST), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))


def _built(*, output: RunOutput) -> set[tuple[str, str]]:
    return {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    }


def test_a_run_publishes_a_data_set_with_group_rows_from_its_zip(
    tmp_path: Path,
) -> None:
    archive = _archive(tmp_path=tmp_path, lines=_lines())
    routes = _served(archive=archive, etag=FIRST)

    output = _run(tmp_path=tmp_path, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(RAW, KEY), (RATES, KEY)}
    assert dict(DiskStore(location=tmp_path / "space").resolve(asset=RATES)) == GOLDEN


def test_a_file_bis_has_not_revised_is_only_asked_after(tmp_path: Path) -> None:
    sleep = sleeper()
    _first(tmp_path=tmp_path, sleep=sleep)
    archive = _archive(tmp_path=tmp_path, lines=_lines())
    routes = _served(archive=archive, etag=FIRST)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.results == ()
    # Asked after with a HEAD, and found the same
    assert routes.downloads() == []
    assert {seen.method for seen in routes.seen if seen.at == URL} == {"HEAD"}


def test_a_revision_is_found_by_its_etag_and_built_again(tmp_path: Path) -> None:
    sleep = sleeper()
    _first(tmp_path=tmp_path, sleep=sleep)
    archive = _archive(tmp_path=tmp_path, lines=_revised())
    routes = _served(archive=archive, etag=SECOND)

    second = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert second.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=second) == {(RAW, KEY), (RATES, KEY)}
    # Asked after with a HEAD, then fetched again, at the url it always had
    assert [(seen.method, seen.at) for seen in routes.seen if seen.at == URL] == [
        ("HEAD", URL),
        ("GET", URL),
    ]
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset=RATES)[KEY]
    assert published != GOLDEN[KEY]
    added = store.scan_object(content=published).collect().filter(time_period="2026-12")
    # The month added has its group's unit, as the month before it has
    assert added.select("ref_area", "obs_value", "unit_measure").rows() == [
        ("ZZA: Fixtureland", 100.9, "index_2020_100")
    ]


def test_a_zip_missing_a_group_row_fails_its_build(tmp_path: Path) -> None:
    # The row of the one group of real rates, written once as it has one
    # series: its action, then no frequency, where the series' own has one
    lines = [line for line in _lines() if ",I,,R: Real," not in line]
    routes = _served(archive=_archive(tmp_path=tmp_path, lines=lines), etag=FIRST)

    output = _run(tmp_path=tmp_path, routes=routes, sleep=sleeper())

    (failed,) = [result for result in output.results if isinstance(result, Failed)]
    assert (failed.asset, failed.key) == (RATES, KEY)
    assert NO_GROUP in failed.error
    assert dict(DiskStore(location=tmp_path / "space").resolve(asset=RATES)) == {}
