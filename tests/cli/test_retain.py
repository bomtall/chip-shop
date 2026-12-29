from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.cli.main import KEPT_FOR, ExitStatus
from fryer.run.output import RetainOutput
from tests.cli.fixture import said
from tests.cli.test_rollback import _revised

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.cli.machine import Machine


def test_a_dry_run_lists_what_retention_would_remove_and_removes_nothing(
    tmp_path: Path,
) -> None:
    sleep, machine, first = _revised(tmp_path=tmp_path)
    sleep.clock.advance(by=KEPT_FOR + timedelta(days=1))

    listed = _retained(machine=machine, argv=["--dry-run"])
    done = _retained(machine=machine, argv=[])

    assert listed.dry_run
    assert listed.snapshots == (first.run.run,)
    assert len(listed.objects) == 1
    assert done.model_copy(update={"dry_run": True}) == listed


def test_a_pinned_run_keeps_its_snapshot(tmp_path: Path) -> None:
    sleep, machine, first = _revised(tmp_path=tmp_path)
    sleep.clock.advance(by=KEPT_FOR + timedelta(days=1))

    pinned = _retained(machine=machine, argv=["--pin", first.run.run])

    assert pinned.pinned == (first.run.run,)
    assert pinned.snapshots == ()
    assert pinned.objects == ()


def test_retention_says_what_it_removed(tmp_path: Path) -> None:
    sleep, machine, first = _revised(tmp_path=tmp_path)
    sleep.clock.advance(by=KEPT_FOR + timedelta(days=1))

    done = said(argv=["retain"], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    lines = done.out.splitlines()
    assert "pinned: none" in lines[0]
    assert lines[1].startswith("removed snapshots: 1, objects: 1, bytes: ")
    assert lines[3].split() == ["snapshot", first.run.run]
    assert lines[4].split()[0] == "object"


def test_retention_without_a_space_to_write_to_is_refused(tmp_path: Path) -> None:
    _, machine, _ = _revised(tmp_path=tmp_path)
    machine = replace(machine, environ={"FRYER_ENV": "dev"})

    done = said(argv=["retain"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert "fryer retain: retention removes what a run wrote" in done.err


def _retained(*, machine: Machine, argv: list[str]) -> RetainOutput:
    done = said(argv=["retain", "--json", *argv], machine=machine)
    assert done.status == ExitStatus.SUCCEEDED, done.err
    return RetainOutput.model_validate_json(done.out)
