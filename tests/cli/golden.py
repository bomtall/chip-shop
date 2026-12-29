import json
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING
from unittest import mock

from fryer.cli.checkout import Tree
from fryer.cli.main import KEPT_FOR
from fryer.core.golden import Golden
from fryer.run.output import Command
from tests.cli.commits import FixedCommits
from tests.cli.fixture import (
    CODE,
    SALES,
    fixture_machine,
    in_space,
    revised_fixture,
    said,
    served_fixture,
)
from tests.examples.golden import DATASETS
from tests.fetch.local import mock_transport, sleeper
from tests.run.goldens import FixedGoldens
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from fryer.cli.machine import Machine
    from tests.fetch.local import Sleeper

GOLDEN = Path(__file__).parent / "golden"
# Against the fixture served as the source serves it, in a new space: the plan
# before the first run, that run, the status after it and that run verified;
# and, in a space of its own, a backfill of one table key, which fetches its
# raw and nothing else
ORDER = (Command.PLAN, Command.RUN, Command.STATUS)
# The first run's id, its random part fixed
FIRST_RUN = "20261101T020000Z-0000"
BACKFILL = (Command.BACKFILL, "--asset", SALES, "--from", "2013", "--to", "2013")
# Against main, where sales listed every year and its 2024 built to another
# hash, the regions were as now, the street crime was declared and the
# postcode points not yet: so sales promotes, a change its golden declares
AGAINST = (Command.PLAN, "--against", "main")
MAIN = CODE.model_copy(update={"git_sha": "1" * 40})
REGIONS = "ons.regions_december_2023"
CRIME = "police.street_crime"
POINTS = "os.code_point_open"
SALES_NOW = Golden(content={"2013": synthetic_hash(label="2013"), "2024": "b" * 64})
SALES_MAIN = Golden(content={**SALES_NOW.content, "2024": "a" * 64})


def golden_path(*, command: Command) -> Path:
    return GOLDEN / f"{command}.json"


def golden_texts(*, folder: Path) -> dict[Command, str]:
    # At a frozen time, with the run id's random part fixed, so nothing in the
    # output needs to be left out of the comparison
    texts: dict[Command, str] = {}
    apart = folder / Command.BACKFILL
    apart.mkdir()
    with mock.patch("secrets.token_hex", return_value="0000"):
        machine = _machine(folder=folder)
        for command in ORDER:
            texts[command] = _printed(argv=[command], machine=machine)
        texts[Command.VERIFY] = _printed(
            argv=[Command.VERIFY, FIRST_RUN], machine=machine
        )
        texts[Command.BACKFILL] = _printed(
            argv=list(BACKFILL), machine=_machine(folder=apart)
        )
        texts[Command.ROLLBACK] = rolled_back(folder=folder / Command.ROLLBACK)
        texts[Command.RETAIN] = retained(folder=folder / Command.RETAIN)
    texts[Command.PLAN_AGAINST] = _printed(
        argv=list(AGAINST), machine=against_machine(folder=folder / "against")
    )
    return texts


def rolled_back(*, folder: Path) -> str:
    return _rolling_back(folder=folder).rollback


def retained(*, folder: Path) -> str:
    # Once the rollback is over a month old, the two snapshots it and the
    # night before it replaced go, and with them the revised 2024, which the
    # rollback rejected
    rolling = _rolling_back(folder=folder)
    rolling.sleep.clock.advance(by=KEPT_FOR + timedelta(days=1))
    return _printed(argv=[Command.RETAIN], machine=rolling.machine)


@dataclass(frozen=True, kw_only=True)
class _RollingBack:
    machine: Machine
    sleep: Sleeper
    rollback: str


def _rolling_back(*, folder: Path) -> _RollingBack:
    # In a space of its own: the fixture published, then 2024 revised at the
    # source and published the next night, then that night rolled back
    folder.mkdir()
    sleep = sleeper()
    machine = fixture_machine(
        folder=folder,
        environ=in_space(folder=folder),
        sleep=sleep,
        routes=served_fixture(),
    )
    first = json.loads(_printed(argv=[Command.RUN], machine=machine))
    sleep.clock.advance(by=timedelta(days=1))
    revised = revised_fixture()
    machine = replace(machine, transport=lambda: mock_transport(routes=revised))
    _printed(argv=[Command.RUN], machine=machine)
    sleep.clock.advance(by=timedelta(hours=1))
    return _RollingBack(
        machine=machine,
        sleep=sleep,
        rollback=_printed(
            argv=[Command.ROLLBACK, first["run"]["run"]], machine=machine
        ),
    )


def against_machine(*, folder: Path) -> Machine:
    folder.mkdir()
    machine = _machine(folder=folder)
    _copy(datasets=machine.datasets, names=(REGIONS, POINTS))
    main = folder / "main"
    main.mkdir()
    _copy(datasets=main, names=(SALES, REGIONS, CRIME))
    return replace(
        machine,
        goldens=FixedGoldens(
            now_held={SALES: SALES_NOW},
            commits={MAIN.git_sha: {SALES: SALES_MAIN}},
        ),
        commits=FixedCommits(trees={"main": Tree(code=MAIN, datasets=main)}),
    )


def _copy(*, datasets: Path, names: tuple[str, ...]) -> None:
    for name in names:
        file = f"{name}.toml"
        (datasets / file).write_text((DATASETS / file).read_text(encoding="utf-8"))


def _machine(*, folder: Path) -> Machine:
    return fixture_machine(
        folder=folder,
        environ=in_space(folder=folder),
        sleep=sleeper(),
        routes=served_fixture(),
    )


def _printed(*, argv: list[str], machine: Machine) -> str:
    done = said(argv=[*argv, "--json"], machine=machine)
    assert done.status == 0, done.err
    return done.out
