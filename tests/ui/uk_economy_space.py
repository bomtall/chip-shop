import hashlib
from typing import TYPE_CHECKING

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import run_command
from fryer.cli.machine import Machine
from fryer.core.clock import FrozenClock
from fryer.core.load import load_declaration
from fryer.run.key_filter import EVERY_KEY
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui.uk_economy import BY_MONTH, BY_YEAR
from tests.cli.commits import NO_COMMITS
from tests.cli.fixture import CODE, WAIVERS, Served
from tests.examples.golden import AFTER_EVERY_KEY, DATASETS, input_fixtures
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.test_runner import ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

# Each ONS dataset an aggregate reads, by the aggregate, and the inputs its
# example brings
READ = {
    read: asset
    for asset in (BY_MONTH, BY_YEAR)
    for read in load_declaration(path=DATASETS / f"{asset}.toml").reads
}
INPUTS = {read: input_fixtures(asset=asset, read=read) for read, asset in READ.items()}
# As the ONS serves its files
SERVED = "text/csv;charset=utf-8"


def uk_economy_run(*, folder: Path) -> RunOutput:
    # A night's run, as a scheduled one runs, of what the dashboard reads:
    # the aggregates' examples, built from the series they bring, each
    # fetched as the ONS serves it, after the examples' releases
    sleep = Sleeper(clock=FrozenClock(at=AFTER_EVERY_KEY))
    machine = Machine(
        environ={"FRYER_ENV": "dev", "FRYER_PATH_WRITE": str(folder / "space")},
        user="someone",
        clock=sleep.clock,
        sleep=sleep,
        transport=lambda: mock_transport(routes=_routes()),
        datasets=_datasets(folder=folder / "datasets"),
        waivers=WAIVERS,
        code=lambda: CODE,
        goldens=UNDECLARED,
        commits=NO_COMMITS,
        console=CONSOLE,
        serve=Served(),
    )
    return run_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)


def uk_economy_space(*, folder: Path) -> Path:
    # The tree fryer ui would name, once the run has published
    uk_economy_run(folder=folder)
    return folder / "space" / ACCESS_CLASS


def _datasets(*, folder: Path) -> Path:
    # The aggregates and what they read alone, as declared
    folder.mkdir()
    for asset in (BY_MONTH, BY_YEAR, *READ):
        declared = DATASETS / f"{asset}.toml"
        (folder / declared.name).write_bytes(declared.read_bytes())
    return folder


def _routes() -> Routes:
    # Each dataset's one file at its url, the key in it
    replies: dict[str, list[Reply]] = {}
    for read, keys in INPUTS.items():
        source = load_declaration(path=DATASETS / f"{read}.toml").source
        assert source is not None
        assert source.url is not None
        for key, path in keys.items():
            data = path.read_bytes()
            etag = f'"{hashlib.sha1(data, usedforsecurity=False).hexdigest()}"'
            replies[source.url.replace("{key}", key)] = [
                Reply(
                    status=200,
                    headers={"content-type": SERVED, "etag": etag},
                    body=data,
                )
            ]
    return Routes(replies=replies)
