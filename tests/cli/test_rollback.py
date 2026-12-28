from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.cli.main import ExitStatus
from fryer.run.output import PlanOutput, RunOutput
from tests.cli.fixture import (
    SALES,
    fixture_machine,
    in_space,
    revised_fixture,
    said,
    served_fixture,
)
from tests.fetch.local import mock_transport, sleeper

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.cli.machine import Machine
    from tests.fetch.local import Sleeper


def _revised(*, tmp_path: Path) -> tuple[Sleeper, Machine, RunOutput]:
    # The fixture published, then 2024 revised at the source and published
    sleep = sleeper()
    machine = fixture_machine(
        folder=tmp_path,
        environ=in_space(folder=tmp_path),
        sleep=sleep,
        routes=served_fixture(),
    )
    first = RunOutput.model_validate_json(
        said(argv=["run", "--json"], machine=machine).out
    )
    sleep.clock.advance(by=timedelta(days=1))
    routes = revised_fixture()
    machine = replace(machine, transport=lambda: mock_transport(routes=routes))
    assert said(argv=["run"], machine=machine).status == ExitStatus.SUCCEEDED
    sleep.clock.advance(by=timedelta(hours=1))
    return sleep, machine, first


def test_a_rollback_says_what_it_withdrew_and_the_plan_says_why_it_stays(
    tmp_path: Path,
) -> None:
    sleep, machine, first = _revised(tmp_path=tmp_path)

    done = said(argv=["rollback", first.run.run], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert done.err == ""
    lines = done.out.splitlines()
    assert lines[1] == f"readers see what run {first.run.run} published"
    assert lines[2].split() == ["asset", "key", "withdrawn", "restored", "rejected"]
    assert [line.split()[::4] for line in lines[3:]] == [
        [SALES, "yes"],
        [f"raw.{SALES}", "no"],
    ]
    sleep.clock.advance(by=timedelta(days=1))
    assert said(argv=["run"], machine=machine).status == ExitStatus.SUCCEEDED
    planned = PlanOutput.model_validate_json(
        said(argv=["plan", "--json"], machine=machine).out
    )
    assert {each.key: each.reason for each in planned.keys if each.asset == SALES} == {
        "2024": "its data id was rejected by a rollback; waiting for a fix",
        "2013": "data id matches",
    }


def test_a_rollback_to_a_run_that_published_nothing_is_refused(
    tmp_path: Path,
) -> None:
    _, machine, _ = _revised(tmp_path=tmp_path)

    done = said(argv=["rollback", "20200101T000000Z-0000"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err == (
        "fryer rollback: run 20200101T000000Z-0000 published no snapshot the"
        " ledger records\n"
    )
