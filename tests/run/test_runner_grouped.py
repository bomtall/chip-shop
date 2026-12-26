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
from tests.fetch.local import Reply, Routes, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

RATES = "bis.effective_exchange_rates"
RAW = f"raw.{RATES}"
KEY = "all"
URL = "https://data.bis.org/static/bulk/WS_EER_csv_flat.zip"
GOLDEN = read_golden(asset=RATES).content


def _graph(*, tmp_path: Path) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir()
    name = f"{RATES}.toml"
    (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _archive(*, tmp_path: Path, drop: str | None) -> bytes:
    # The fixture zipped as BIS serves it, with no row holding drop, if given
    folder = tmp_path / "member"
    folder.mkdir()
    (fixture,) = fixtures(asset=RATES)[KEY].iterdir()
    lines = fixture.read_text(encoding="utf-8").splitlines(keepends=True)
    kept = [line for line in lines if drop is None or drop not in line]
    (folder / fixture.name).write_text("".join(kept), encoding="utf-8")
    return zip_folder(folder=folder, to=tmp_path / "served.zip").read_bytes()


def _run(*, tmp_path: Path, archive: bytes) -> RunOutput:
    served = Reply(
        status=200, headers={"content-type": "application/zip"}, body=archive
    )
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=Routes(replies={URL: [served]})),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=Settings(env=Env.DEV, path_write=tmp_path / "space", path_read=()),
            graph=_graph(tmp_path=tmp_path),
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
        )


def test_a_run_publishes_a_data_set_with_group_rows_from_its_zip(
    tmp_path: Path,
) -> None:
    output = _run(tmp_path=tmp_path, archive=_archive(tmp_path=tmp_path, drop=None))

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    } == {(RAW, KEY), (RATES, KEY)}
    assert dict(DiskStore(location=tmp_path / "space").resolve(asset=RATES)) == GOLDEN


def test_a_zip_missing_a_group_row_fails_its_build(tmp_path: Path) -> None:
    # The row of the one group of real rates, written once as it has one
    # series: its action, then no frequency, where the series' own has one
    archive = _archive(tmp_path=tmp_path, drop=",I,,R: Real,")

    output = _run(tmp_path=tmp_path, archive=archive)

    (failed,) = [result for result in output.results if isinstance(result, Failed)]
    assert (failed.asset, failed.key) == (RATES, KEY)
    assert NO_GROUP in failed.error
    assert dict(DiskStore(location=tmp_path / "space").resolve(asset=RATES)) == {}
