from pathlib import Path
from typing import TYPE_CHECKING
from unittest import mock

from fryer.run.output import Command
from tests.cli.fixture import SALES, fixture_machine, in_space, said, served_fixture
from tests.fetch.local import sleeper

if TYPE_CHECKING:
    from fryer.cli.machine import Machine

GOLDEN = Path(__file__).parent / "golden"
# Against the fixture served as the source serves it, in a new space: the plan
# before the first run, that run, and the status after it; and, in a space of
# its own, a backfill of one table key, which fetches its raw and nothing else
ORDER = (Command.PLAN, Command.RUN, Command.STATUS)
BACKFILL = (Command.BACKFILL, "--asset", SALES, "--from", "2013", "--to", "2013")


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
        texts[Command.BACKFILL] = _printed(
            argv=list(BACKFILL), machine=_machine(folder=apart)
        )
    return texts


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
