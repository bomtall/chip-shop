import os
import select
import signal
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn

import pytest

from fryer.run.lock import write_lock
from fryer.store.ledger_export import (
    FetchRow,
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepRow,
    VersionRow,
    VersionStatus,
    current_export,
)
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.manifests import MANIFESTS
from tests.fetch.local import sleeper
from tests.run.killed import (
    KILLS,
    STOPPED,
    WHOLE,
    WORKED,
    Asked,
    Stage,
    counting,
    run_fixture,
    stopping,
)
from tests.run.test_runner import GOLDEN, SALES, _ledger, _store

if TYPE_CHECKING:
    from tests.fetch.local import Sleeper

# Where SIGKILL leaves what a KeyboardInterrupt would have cleared: a download,
# raw or a table written in tmp/, a manifest or an export named but not yet
# current, and a publish the ledger was not told of
SIGKILLED = (
    Stage.FETCH,
    Stage.STORE_RAW,
    Stage.STORE_TABLE,
    Stage.SWAP,
    Stage.RECORD_PUBLISH,
    Stage.EXPORT_SWAP,
)
# Long enough for a slow machine to start Python and reach any stage
DEADLINE_SECONDS = 120
# The folder holding the tests package, so the killed run imports it
CHECKOUT = Path(__file__).parents[2]


def _interrupt() -> NoReturn:
    raise KeyboardInterrupt


def _root(*, tmp_path: Path) -> Path:
    return tmp_path / "space" / ACCESS_CLASS


def _assert_killed_cleanly(*, tmp_path: Path) -> None:
    # Readers see all of a publish or none of it, and the ledger names only
    # what the store holds whole
    store = _store(tmp_path=tmp_path)
    assert dict(store.resolve(asset=SALES)) in ({}, GOLDEN)
    ledger = _ledger(tmp_path=tmp_path)
    saved = [*ledger.read(row_type=FetchRow), *ledger.read(row_type=VersionRow)]
    assert all(store.holds(content=each.content_hash) for each in saved)
    # The killed run's lock went with it
    with write_lock(location=tmp_path / "space"):
        pass


def _resumed(*, tmp_path: Path, sleep: Sleeper, asked: Asked, worked: int) -> int:
    # The next run, and how many keys it worked that the killed run had worked
    sleep.clock.advance(by=timedelta(hours=1))
    counted: list[None] = []
    with pytest.MonkeyPatch.context() as patched:
        counting(counted=lambda: counted.append(None), patched=patched)
        finished = run_fixture(tmp_path=tmp_path, sleep=sleep, asked=asked.keys)
    assert finished.run.outcome == RunOutcome.SUCCEEDED
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    ledger = _ledger(tmp_path=tmp_path)
    assert {each.status for each in ledger.read(row_type=VersionRow)} == {
        VersionStatus.PUBLISHED
    }
    # Every manifest left is a publish the ledger records, readers' ledger is
    # as of this run, and nothing half-written is left in tmp/
    root = _root(tmp_path=tmp_path)
    published = {each.run for each in ledger.read(row_type=SnapshotEntryRow)}
    assert {path.stem for path in (root / MANIFESTS).iterdir()} == published
    assert current_export(root=root).name == finished.run.run
    assert list((root / "tmp").iterdir()) == []
    (killed, _) = ledger.read(row_type=RunRow)
    # With no change of logic, a publish the ledger missed is no promotion
    assert StepAction.PROMOTE not in [
        step.action for step in ledger.read(row_type=StepRow)
    ]
    # Ended only if it was killed once it had
    assert (killed.outcome == RunOutcome.INTERRUPTED) == (killed.ended_at is None)
    return worked + len(counted) - WHOLE


@pytest.mark.parametrize("asked", list(Asked))
@pytest.mark.parametrize("stage", list(Stage))
def test_a_run_interrupted_at_any_stage_loses_at_most_the_key_in_flight(
    tmp_path: Path, stage: Stage, asked: Asked
) -> None:
    kill = KILLS[stage]
    sleep = sleeper()
    counted: list[None] = []
    with pytest.MonkeyPatch.context() as patched:
        stopping(kill=kill, stop=_interrupt, patched=patched)
        counting(counted=lambda: counted.append(None), patched=patched)
        with pytest.raises(KeyboardInterrupt):
            run_fixture(tmp_path=tmp_path, sleep=sleep, asked=asked.keys)
    _assert_killed_cleanly(tmp_path=tmp_path)

    lost = _resumed(tmp_path=tmp_path, sleep=sleep, asked=asked, worked=len(counted))

    assert lost == kill.loses


def _lines_until_stopped(*, process: subprocess.Popen[bytes]) -> list[str]:
    # Read without waiting for ever, so a run that never reaches its stage
    # fails the test rather than hang it
    stdout = process.stdout
    assert stdout is not None
    said = b""
    while STOPPED.encode() not in said.split():
        ready, _, _ = select.select([stdout], [], [], DEADLINE_SECONDS)
        assert ready, f"the run never stopped; it said {said!r}"
        piece = os.read(stdout.fileno(), 4096)
        assert piece, f"the run ended before it stopped; it said {said!r}"
        said += piece
    return said.decode().split()


@pytest.mark.parametrize("stage", SIGKILLED)
def test_a_run_killed_with_sigkill_loses_at_most_the_key_in_flight(
    tmp_path: Path, stage: Stage
) -> None:
    # Closed as it ends, killed or not, so no pipe is left open
    with subprocess.Popen(  # noqa: S603 - this Python, running the tests' own module
        [sys.executable, "-m", "tests.run.killed", str(tmp_path), stage, Asked.RUN],
        cwd=CHECKOUT,
        stdout=subprocess.PIPE,
    ) as process:
        try:
            said = _lines_until_stopped(process=process)
        finally:
            process.send_signal(signal.SIGKILL)
    assert process.returncode == -signal.SIGKILL
    _assert_killed_cleanly(tmp_path=tmp_path)
    sleep = sleeper()

    lost = _resumed(
        tmp_path=tmp_path, sleep=sleep, asked=Asked.RUN, worked=said.count(WORKED)
    )

    assert lost == KILLS[stage].loses
