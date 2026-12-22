from pathlib import Path
from unittest import mock

from fryer.run.output import Command
from tests.cli.fixture import fixture_machine, in_space, said, served_fixture
from tests.fetch.local import sleeper

GOLDEN = Path(__file__).parent / "golden"
# Each command once, in a new space, against the fixture served as the source
# serves it: the plan before the first run, that run, and the status after it
ORDER = (Command.PLAN, Command.RUN, Command.STATUS)


def golden_path(*, command: Command) -> Path:
    return GOLDEN / f"{command}.json"


def golden_texts(*, folder: Path) -> dict[Command, str]:
    # At a frozen time, with the run id's random part fixed, so nothing in the
    # output needs to be left out of the comparison
    machine = fixture_machine(
        folder=folder,
        environ=in_space(folder=folder),
        sleep=sleeper(),
        routes=served_fixture(),
    )
    texts: dict[Command, str] = {}
    with mock.patch("secrets.token_hex", return_value="0000"):
        for command in ORDER:
            done = said(argv=[command, "--json"], machine=machine)
            assert done.status == 0, done.err
            texts[command] = done.out
    return texts
