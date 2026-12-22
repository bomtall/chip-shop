import json
import sys
from dataclasses import replace
from functools import partial
from typing import TYPE_CHECKING

import pytest

from fryer.cli.checkout import checkout_code
from fryer.cli.main import ExitStatus, entry
from fryer.run.lock import write_lock
from fryer.run.output import PlanOutput, RunOutput, StatusOutput
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import RunOutcome, StepAction, StepOutcome, StepRow
from fryer.store.lookup import ACCESS_CLASS
from tests.cli.fixture import (
    CSV,
    FIXTURES,
    RAW,
    SALES,
    fixture_machine,
    fixture_routes,
    in_space,
    said,
    served_fixture,
)
from tests.cli.repo import committed
from tests.fetch.local import NOT_FOUND, Reply, Routes, sleeper
from tests.run.sample_output import THIRD, THIRD_RUN
from tests.store.sample_export import sample_rows, sample_time

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.cli.machine import Machine


def _machine(*, tmp_path: Path, routes: Routes) -> Machine:
    return fixture_machine(
        folder=tmp_path,
        environ=in_space(folder=tmp_path),
        sleep=sleeper(),
        routes=routes,
    )


def _plan(*, machine: Machine, options: list[str]) -> PlanOutput:
    done = said(argv=["plan", "--json", *options], machine=machine)
    assert done.status == ExitStatus.SUCCEEDED
    return PlanOutput.model_validate_json(done.out)


def _reasons(*, plan: PlanOutput) -> dict[tuple[str, str], str]:
    return {(each.asset, each.key): each.reason for each in plan.keys}


def test_a_second_run_does_nothing_and_says_so(tmp_path: Path) -> None:
    routes = served_fixture()
    machine = _machine(tmp_path=tmp_path, routes=routes)
    first = said(argv=["run"], machine=machine)
    asked = len(routes.seen)

    second = said(argv=["run"], machine=machine)

    assert first.status == second.status == ExitStatus.SUCCEEDED
    assert first.err == second.err == ""
    assert "raw.land_registry.price_paid  2024  succeeded  207a99623575" in first.out
    assert second.out.endswith(
        ": succeeded, started 2026-11-01T02:00:03Z,"
        " ended 2026-11-01T02:00:03Z\nnothing to do\n"
    )
    assert len(routes.seen) == asked
    after = _plan(machine=machine, options=[])
    assert {each.state for each in after.keys} == {"current"}


def test_plan_changes_nothing(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    done = said(argv=["plan"], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert done.out.startswith("planned at 2026-11-01T02:00:00Z\nasset")
    assert "land_registry.price_paid      2013  missing" in done.out
    assert not (tmp_path / "space").exists()


def test_a_run_with_a_failed_key_exits_non_zero(tmp_path: Path) -> None:
    served = Reply(
        status=200, headers={"content-type": CSV}, body=FIXTURES["2013"].read_bytes()
    )
    routes = fixture_routes(files={"2013": served, "2024": NOT_FOUND})
    machine = _machine(tmp_path=tmp_path, routes=routes)

    done = said(argv=["run", "--json"], machine=machine)

    assert done.status == ExitStatus.FAILED
    output = RunOutput.model_validate_json(done.out)
    assert output.run.outcome == RunOutcome.FAILED
    assert [(each.asset, each.key, each.outcome) for each in output.results] == [
        (RAW, "2024", StepOutcome.FAILED),
        (RAW, "2013", StepOutcome.SUCCEEDED),
        (SALES, "2024", StepOutcome.SKIPPED),
        (SALES, "2013", StepOutcome.SUCCEEDED),
    ]


def test_a_run_with_a_held_key_exits_apart_from_a_failed_one(tmp_path: Path) -> None:
    refund = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"-5"', 1)
    files = {
        key: Reply(status=200, headers={"content-type": CSV}, body=body)
        for key, body in (("2013", FIXTURES["2013"].read_bytes()), ("2024", refund))
    }
    machine = _machine(tmp_path=tmp_path, routes=fixture_routes(files=files))

    done = said(argv=["run", "--json"], machine=machine)

    assert done.status == ExitStatus.HELD
    output = RunOutput.model_validate_json(done.out)
    assert output.run.outcome == RunOutcome.HELD
    assert [(each.asset, each.key, each.outcome) for each in output.results] == [
        (RAW, "2024", StepOutcome.SUCCEEDED),
        (RAW, "2013", StepOutcome.SUCCEEDED),
        (SALES, "2024", StepOutcome.HELD),
        (SALES, "2013", StepOutcome.SUCCEEDED),
    ]


def test_a_key_still_waiting_out_its_backoff_keeps_a_run_failed(
    tmp_path: Path,
) -> None:
    served = Reply(
        status=200, headers={"content-type": CSV}, body=FIXTURES["2013"].read_bytes()
    )
    routes = fixture_routes(files={"2013": served, "2024": NOT_FOUND})
    machine = _machine(tmp_path=tmp_path, routes=routes)
    said(argv=["run"], machine=machine)

    # The same time, so the failed key's backoff has not passed: nothing is
    # tried, but what stands is a failure
    again = said(argv=["run", "--json"], machine=machine)

    assert again.status == ExitStatus.FAILED
    output = RunOutput.model_validate_json(again.out)
    assert output.run.outcome == RunOutcome.FAILED
    assert output.results == ()


def test_plan_and_run_take_the_same_budget(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=served_fixture())
    budget = ["--max-keys", "2"]

    planned = _plan(machine=machine, options=budget)
    done = said(argv=["run", "--json", *budget], machine=machine)

    left = "not fetched yet; left for a later run, past the run's key budget"
    assert _reasons(plan=planned)[RAW, "2013"] == left
    built = RunOutput.model_validate_json(done.out).results
    assert [(each.asset, each.key) for each in built] == [
        (RAW, "2024"),
        (SALES, "2024"),
    ]


def test_plan_says_what_a_run_leaves_while_a_key_waits_out_its_backoff(
    tmp_path: Path,
) -> None:
    served = Reply(
        status=200, headers={"content-type": CSV}, body=FIXTURES["2013"].read_bytes()
    )
    routes = fixture_routes(files={"2013": served, "2024": NOT_FOUND})
    machine = _machine(tmp_path=tmp_path, routes=routes)
    budget = ["--max-keys", "2"]
    said(argv=["run", *budget], machine=machine)

    planned = _plan(machine=machine, options=budget)
    done = said(argv=["run", "--json", *budget], machine=machine)

    # The waiting key costs nothing, so both keys of 2013 fit in the budget
    reasons = _reasons(plan=planned)
    assert "left for a later run, waiting out its backoff until" in reasons[RAW, "2024"]
    assert "left for a later run, as it reads" in reasons[SALES, "2024"]
    assert "left for a later run" not in reasons[SALES, "2013"]
    built = RunOutput.model_validate_json(done.out).results
    assert [(each.asset, each.key) for each in built] == [
        (RAW, "2013"),
        (SALES, "2013"),
    ]


def _first_run_of_two_keys(*, tmp_path: Path) -> Machine:
    # Estimates come from what the first run did, so the next keys have some
    machine = _machine(tmp_path=tmp_path, routes=served_fixture())
    said(argv=["run", "--max-keys", "2"], machine=machine)
    return machine


def test_the_byte_line_is_taken_from_its_option(tmp_path: Path) -> None:
    machine = _first_run_of_two_keys(tmp_path=tmp_path)
    roomy = _plan(machine=machine, options=[])
    size = next(
        each.estimated_bytes
        for each in roomy.keys
        if (each.asset, each.key) == (RAW, "2013")
    )
    assert size is not None

    room = _plan(machine=machine, options=["--max-bytes", str(size)])
    cut = _plan(machine=machine, options=["--max-bytes", str(size - 1)])

    assert _reasons(plan=room)[RAW, "2013"] == "not fetched yet"
    assert _reasons(plan=cut)[RAW, "2013"] == (
        "not fetched yet; left for a later run, past the run's byte budget"
    )


def test_the_time_line_is_taken_in_minutes(tmp_path: Path) -> None:
    # The first fetch took a few seconds of the fixture's clock, under a minute
    # but over a second, so a minute read as a second would cut the next key
    machine = _first_run_of_two_keys(tmp_path=tmp_path)

    room = _plan(machine=machine, options=["--max-minutes", "1"])
    cut = _plan(machine=machine, options=["--max-minutes", "0"])

    assert _reasons(plan=room)[RAW, "2013"] == "not fetched yet"
    assert _reasons(plan=cut)[RAW, "2013"] == (
        "not fetched yet; left for a later run, past the run's time budget"
    )


def test_the_spend_line_is_taken_from_its_option(tmp_path: Path) -> None:
    # Nothing is paid for, so no budget for spend cuts a key yet
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    free = _plan(machine=machine, options=["--max-spend-gbp", "0"])
    paid = _plan(machine=machine, options=["--max-spend-gbp", "2.5"])

    assert free == paid


@pytest.mark.parametrize(
    ("option", "value", "refusal"),
    [
        ("--max-keys", "many", "'many' is not a whole number"),
        ("--max-bytes", "-1", "-1 is below zero"),
        ("--max-minutes", "1.5", "'1.5' is not a whole number"),
        ("--max-spend-gbp", "free", "'free' is not a number"),
        ("--max-spend-gbp", "-0.5", "-0.5 is not a sum of pounds from zero up"),
        ("--max-spend-gbp", "inf", "inf is not a sum of pounds from zero up"),
        ("--max-spend-gbp", "nan", "nan is not a sum of pounds from zero up"),
    ],
)
def test_a_budget_that_is_not_one_is_refused(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    option: str,
    value: str,
    refusal: str,
) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    with pytest.raises(SystemExit) as raised:
        said(argv=["run", option, value], machine=machine)

    assert raised.value.code == 2  # noqa: PLR2004 - argparse's own status
    assert refusal in capsys.readouterr().err
    assert not (tmp_path / "space").exists()


@pytest.mark.parametrize("command", ["plan", "status"])
def test_plan_and_status_need_the_space_a_run_writes_to(
    tmp_path: Path, command: str
) -> None:
    machine = fixture_machine(
        folder=tmp_path,
        environ={"FRYER_ENV": "dev"},
        sleep=sleeper(),
        routes=Routes(replies={}),
    )

    done = said(argv=[command], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err == (
        f"fryer {command}: this reads the space a run writes to,"
        " so it needs FRYER_PATH_WRITE\n"
    )


def test_settings_that_do_not_load_are_refused(tmp_path: Path) -> None:
    machine = fixture_machine(
        folder=tmp_path, environ={}, sleep=sleeper(), routes=Routes(replies={})
    )

    done = said(argv=["run"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert "fryer run: FRYER_ENV must be one of" in done.err


def test_a_second_run_is_refused_while_one_holds_the_lock(tmp_path: Path) -> None:
    routes = served_fixture()
    machine = _machine(tmp_path=tmp_path, routes=routes)

    with write_lock(location=tmp_path / "space"):
        done = said(argv=["run"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert "only one may at a time" in done.err
    assert routes.seen == []


def test_a_checkout_uv_cannot_export_is_refused(tmp_path: Path) -> None:
    # Such as one whose lock is missing or out of date
    checkout = tmp_path / "checkout"
    committed(folder=checkout)
    (checkout / "pyproject.toml").write_text(
        '[project]\nname = "example"\nversion = "0"\n', encoding="utf-8"
    )
    machine = replace(
        _machine(tmp_path=tmp_path, routes=Routes(replies={})),
        code=partial(checkout_code, source=checkout / "src"),
    )

    done = said(argv=["plan"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err.startswith(f"fryer plan: uv export failed in {checkout}: error:")
    assert done.err.count("\n") == 1


def test_a_hold_the_export_gives_no_reason_for_is_refused(tmp_path: Path) -> None:
    at = sample_time(day=3, minute=4)
    held = StepRow(
        run=THIRD,
        action=StepAction.VALIDATE,
        asset=SALES,
        key="2025",
        started_at=at,
        ended_at=at,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=StepOutcome.HELD,
        error=None,
    )
    ledger = Ledger(folder=tmp_path / "ledger")
    rows = [row for table in sample_rows().values() for row in table]
    ledger.record(rows=[*rows, THIRD_RUN, held])
    ledger.export(root=tmp_path / "space" / ACCESS_CLASS, run=THIRD)
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    done = said(argv=["status"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err == (
        f"fryer status: {SALES} 2025 was held in run {THIRD},"
        " but the ledger records no check that failed\n"
    )


def test_each_exit_status_is_its_own() -> None:
    # A scheduler reads these; 1 is Python's for a fault, 2 argparse's
    assert [int(each) for each in ExitStatus] == [0, 3, 4, 5]


def test_status_in_a_space_never_run_in(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    done = said(argv=["status"], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert done.out == (
        "checked at 2026-11-01T02:00:00Z\nno run yet\n\nheld\nnone\n\nfreshness\nnone\n"
    )


def test_the_console_script_runs_on_this_machine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The real clock, settings, checkout, uv and git; plan and status reach no
    # network, so neither opens the transport
    monkeypatch.setenv("FRYER_ENV", "dev")
    monkeypatch.setenv("FRYER_PATH_WRITE", str(tmp_path / "space"))
    monkeypatch.setattr(sys, "argv", ["fryer", "status", "--json"])

    with pytest.raises(SystemExit) as status:
        entry()

    assert status.value.code == ExitStatus.SUCCEEDED
    assert StatusOutput.model_validate_json(capsys.readouterr().out).last_run is None
    monkeypatch.setattr(sys, "argv", ["fryer", "plan", "--json"])

    with pytest.raises(SystemExit) as plan:
        entry()

    assert plan.value.code == ExitStatus.SUCCEEDED
    keys = json.loads(capsys.readouterr().out)["keys"]
    # Every year since the declaration's start, as no fixture stands in here
    assert any(each["asset"] == RAW and each["key"] == "1995" for each in keys)
    assert not (tmp_path / "space").exists()
