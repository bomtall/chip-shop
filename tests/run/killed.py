import sys
import threading
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn

import pytest

from fryer.fetch import client as client_module
from fryer.fetch.client import HttpClient
from fryer.run import runner as runner_module
from fryer.run.key_filter import EVERY_KEY, KeyFilter
from fryer.store import ledger as ledger_module
from fryer.store import manifests as manifests_module
from fryer.store import objects as objects_module
from fryer.store import raw as raw_module
from fryer.store.disk import DiskStore
from fryer.store.ledger import Ledger
from tests.fetch.local import sleeper
from tests.run.test_runner import FIXTURES, SALES, _fixture_routes, _graph, _run_asked

if TYPE_CHECKING:
    from collections.abc import Callable

    from fryer.run.output import RunOutput
    from tests.fetch.local import Sleeper

# What a killed process says on its standard output, a line at a time
WORKED = "worked"
STOPPED = "stopped"
# A backfill of the whole table asset, which takes the raw it reads with it
BACKFILL = KeyFilter(assets=frozenset({SALES}), first=None, last=None)


class Asked(StrEnum):
    # What a run is asked for, by a name that can go on a command line
    RUN = "run"
    BACKFILL = "backfill"

    @property
    def keys(self) -> KeyFilter:
        return {Asked.RUN: EVERY_KEY, Asked.BACKFILL: BACKFILL}[self]


class Stage(StrEnum):
    # Where a run on the fixture is killed: inside each step of a key, at the
    # second key that reaches it, so one key of the stage is done before
    FETCH = "fetch"
    STORE_RAW = "store raw"
    VALIDATE_RAW = "validate raw"
    BUILD = "build"
    STORE_TABLE = "store table"
    PROFILE = "profile"
    VALIDATE = "validate"
    RECORD = "record"
    # And once, at each moment of the publish and after it
    PUBLISH = "publish"
    SWAP = "swap"
    RECORD_PUBLISH = "record publish"
    END = "end"
    EXPORT = "export"
    EXPORT_SWAP = "export swap"


@dataclass(frozen=True, kw_only=True)
class Kill:
    # The call a run is killed at, instead of making it: the nth to owner.name
    owner: object
    name: str
    nth: int
    # How many keys the next run works again: the one in flight, or none once
    # every key is saved
    loses: int


KILLS = {
    # The answer's headers checked and a file open for it, no byte written
    Stage.FETCH: Kill(owner=client_module, name="_check", nth=2, loses=1),
    # The whole download in tmp/, not yet linked into raw/
    Stage.STORE_RAW: Kill(owner=raw_module, name="_link", nth=2, loses=1),
    # In raw/, neither judged nor recorded
    Stage.VALIDATE_RAW: Kill(
        owner=runner_module, name="judge_download", nth=2, loses=1
    ),
    Stage.BUILD: Kill(owner=runner_module, name="build_key", nth=2, loses=1),
    # Its parquet written in tmp/, not yet moved into objects/
    Stage.STORE_TABLE: Kill(owner=objects_module, name="_hashed", nth=2, loses=1),
    Stage.PROFILE: Kill(owner=runner_module, name="profile_key", nth=2, loses=1),
    Stage.VALIDATE: Kill(owner=runner_module, name="judge_key", nth=2, loses=1),
    # Judged, as the ledger is given the second table key's rows: the run's
    # row, its listings, its plan, two fetches, then two builds
    Stage.RECORD: Kill(owner=Ledger, name="record", nth=7, loses=1),
    Stage.PUBLISH: Kill(owner=DiskStore, name="publish", nth=1, loses=0),
    # The manifest linked to its name, current not yet swapped to it
    Stage.SWAP: Kill(owner=manifests_module, name="point", nth=1, loses=0),
    # Current swapped, the ledger not yet told
    Stage.RECORD_PUBLISH: Kill(owner=Ledger, name="record_published", nth=1, loses=0),
    Stage.END: Kill(owner=Ledger, name="end_run", nth=1, loses=0),
    Stage.EXPORT: Kill(owner=ledger_module, name="write_export", nth=1, loses=0),
    # The export moved into ledger-export/, current not yet swapped to it
    Stage.EXPORT_SWAP: Kill(owner=ledger_module, name="point", nth=1, loses=0),
}
# The work a key costs: a download for each raw key, a build for each table key
WORK = ((HttpClient, "download"), (runner_module, "build_key"))
# What a run on the fixture works when nothing stops it
WHOLE = len(FIXTURES) * len(WORK)


def stopping(
    *, kill: Kill, stop: Callable[[], NoReturn], patched: pytest.MonkeyPatch
) -> None:
    real: Callable[..., object] = getattr(kill.owner, kill.name)
    calls: list[None] = []

    def stopped(*args: object, **kwargs: object) -> object:
        calls.append(None)
        if len(calls) == kill.nth:
            stop()
        return real(*args, **kwargs)

    patched.setattr(kill.owner, kill.name, stopped)


def counting(*, counted: Callable[[], None], patched: pytest.MonkeyPatch) -> None:
    # Each call is counted as it begins, so one killed part way counts too
    for owner, name in WORK:
        real: Callable[..., object] = getattr(owner, name)

        def worked(
            *args: object, real: Callable[..., object] = real, **kwargs: object
        ) -> object:
            counted()
            return real(*args, **kwargs)

        patched.setattr(owner, name, worked)


def run_fixture(*, tmp_path: Path, sleep: Sleeper, asked: KeyFilter) -> RunOutput:
    return _run_asked(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path, keys=tuple(FIXTURES)),
        routes=_fixture_routes(),
        sleep=sleep,
        waivers=(),
        asked=asked,
    )


def _say(*, line: str) -> None:
    # Flushed at once, as the process may be killed before it exits
    print(line, flush=True)  # noqa: T201 - read by the test that kills it


def _wait_to_be_killed() -> NoReturn:
    _say(line=STOPPED)
    threading.Event().wait()
    msg = "an event never set returned"
    raise AssertionError(msg)


def main() -> None:
    # Runs the fixture in the space at argv[1], asked as argv[3], and waits at
    # the stage named by argv[2] for the test to kill it with SIGKILL
    tmp_path, stage, asked = Path(sys.argv[1]), Stage(sys.argv[2]), Asked(sys.argv[3])
    with pytest.MonkeyPatch.context() as patched:
        stopping(kill=KILLS[stage], stop=_wait_to_be_killed, patched=patched)
        counting(counted=lambda: _say(line=WORKED), patched=patched)
        run_fixture(tmp_path=tmp_path, sleep=sleeper(), asked=asked.keys)
    msg = f"the run was not stopped at {stage}"
    raise AssertionError(msg)


if __name__ == "__main__":
    main()
