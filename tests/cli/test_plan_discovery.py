from typing import TYPE_CHECKING

from fryer.cli.checkout import CONSOLE
from fryer.cli.machine import Machine
from fryer.cli.main import ExitStatus
from fryer.run.output import PlanOutput
from tests.cli.commits import NO_COMMITS
from tests.cli.fixture import CODE, USER, WAIVERS, Served, in_space, said
from tests.examples.golden import DATASETS
from tests.fetch.local import Routes, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import PLENTY
from tests.run.test_discovery import (
    COLLISIONS,
    DATA,
    FIXTURES,
    LISTED,
    RAW,
    _page,
    _routes,
)

if TYPE_CHECKING:
    from pathlib import Path


def _machine(*, tmp_path: Path, routes: Routes) -> Machine:
    # The collisions alone, as the repo declares them
    datasets = tmp_path / "datasets"
    datasets.mkdir()
    name = f"{COLLISIONS}.toml"
    (datasets / name).write_text((DATASETS / name).read_text(encoding="utf-8"))
    sleep = sleeper()
    return Machine(
        environ=in_space(folder=tmp_path),
        user=USER,
        clock=sleep.clock,
        sleep=sleep,
        transport=lambda: mock_transport(routes=routes),
        datasets=datasets,
        waivers=WAIVERS,
        code=lambda: CODE,
        goldens=UNDECLARED,
        commits=NO_COMMITS,
        console=CONSOLE,
        serve=Served(),
        free_space=PLENTY,
    )


def test_plan_gives_a_discovering_source_the_keys_readers_see(
    tmp_path: Path,
) -> None:
    files = {key: path.read_bytes() for key, path in FIXTURES.items()}
    link = DATA.replace("{key}", "2025")
    later = LISTED.decode().replace(link, f"{link} {DATA.replace('{key}', '2026')}")
    routes = _routes(
        pages=[_page(body=LISTED), _page(body=later.encode())], files=files
    )
    machine = _machine(tmp_path=tmp_path, routes=routes)
    assert said(argv=["run"], machine=machine).status == ExitStatus.SUCCEEDED
    asked = len(routes.seen)

    done = said(argv=["plan", "--json"], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    planned = PlanOutput.model_validate_json(done.out).keys
    # The page now lists 2026 too, but a plan asks no source, so it is not shown
    assert {(each.asset, each.key, each.state) for each in planned} == {
        (asset, key, "current") for asset in (RAW, COLLISIONS) for key in FIXTURES
    }
    assert len(routes.seen) == asked
