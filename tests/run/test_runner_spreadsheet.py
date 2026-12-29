from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from fryer.core.clock import FrozenClock
from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.core.workbook import WorkbookFormat
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built, Held
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from fryer.validate.validator import ValidatorName
from tests.clean.visits import CELLS, COVER, MEDIA_TYPES, visits
from tests.core.declarations import SPREADSHEET, write_declaration
from tests.core.workbooks import Sheet, workbook
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

VISITS = "example.visits"
RAW = f"raw.{VISITS}"
KEY = "all"
FILE = "https://data.example.org/visits-all.ods"
AT = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
FIRST, SECOND = "a" * 40, "b" * 40


def _served(*, body: bytes, etag: str) -> Routes:
    # Served as an ODS file, with an ETag a release changes
    headers = {"content-type": MEDIA_TYPES["ods"], "etag": f'"{etag}"'}
    return Routes(replies={FILE: [Reply(status=200, headers=headers, body=body)]})


def _graph(*, tmp_path: Path) -> Graph:
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    write_declaration(directory=folder, name=VISITS, text=SPREADSHEET)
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


def test_a_workbook_is_fetched_judged_and_built_as_declared(tmp_path: Path) -> None:
    sleep = Sleeper(clock=FrozenClock(at=AT))
    body = visits(form=WorkbookFormat.ODS, cells=CELLS, merged=())

    output = _run(tmp_path=tmp_path, routes=_served(body=body, etag=FIRST), sleep=sleep)

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    } == {(RAW, KEY), (VISITS, KEY)}
    store = DiskStore(location=tmp_path / "space")
    built = store.scan_object(content=store.resolve(asset=VISITS)[KEY]).collect()
    assert sorted(built.select("site", "visits").rows(), key=str) == sorted(
        [
            ("Fixtureland Museum", 1200),
            ("Fixture-on-Sea Gallery", None),
            ("Fixtureland Museum", 1300),
        ],
        key=str,
    )


def test_a_release_whose_sheet_is_renamed_is_held_before_it_is_built(
    tmp_path: Path,
) -> None:
    sleep = Sleeper(clock=FrozenClock(at=AT))
    body = visits(form=WorkbookFormat.ODS, cells=CELLS, merged=())
    _run(tmp_path=tmp_path, routes=_served(body=body, etag=FIRST), sleep=sleep)
    published = DiskStore(location=tmp_path / "space").resolve(asset=VISITS)[KEY]
    sleep.clock.advance(by=timedelta(days=1))
    renamed = workbook(
        form=WorkbookFormat.ODS, sheets=[COVER, Sheet(name="Table 1", cells=CELLS)]
    )

    output = _run(
        tmp_path=tmp_path, routes=_served(body=renamed, etag=SECOND), sleep=sleep
    )

    assert output.run.outcome == RunOutcome.HELD
    (held,) = [result for result in output.results if isinstance(result, Held)]
    assert (held.asset, held.key) == (RAW, KEY)
    assert {check.validator for check in held.failed_checks} == {
        ValidatorName.RAW_WORKBOOK
    }
    # Readers keep the table built from the last good release
    assert DiskStore(location=tmp_path / "space").resolve(asset=VISITS)[KEY] == (
        published
    )
