import json
import shutil
import sys
from dataclasses import replace
from functools import partial
from importlib.machinery import EXTENSION_SUFFIXES
from typing import TYPE_CHECKING

import pytest

from fryer.cli.checkout import checkout_code
from fryer.cli.main import BACKFILL, DAILY, ExitStatus, entry
from fryer.run.lock import write_lock
from fryer.run.output import Held, PlanOutput, RunOutput, StatusOutput
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    RunOutcome,
    StepAction,
    StepOutcome,
    StepRow,
    Table,
    current_export,
)
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.manifests import CURRENT, MANIFESTS
from tests.cli.fixture import (
    CODE,
    CSV,
    FIXTURES,
    RAW,
    SALES,
    Said,
    fixture_machine,
    fixture_routes,
    in_space,
    said,
    served_fixture,
)
from tests.cli.golden import against_machine
from tests.cli.repo import committed
from tests.fetch.local import NOT_FOUND, Reply, Routes, sleeper
from tests.run.headroom import HEADROOM, FreeBytes
from tests.run.sample_output import THIRD, THIRD_RUN
from tests.store.sample_export import SECOND, sample_rows, sample_time, written_before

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
    fetched = len(routes.downloads())

    second = said(argv=["run"], machine=machine)

    assert first.status == second.status == ExitStatus.SUCCEEDED
    assert first.err == second.err == ""
    assert "raw.land_registry.price_paid  2024  succeeded  207a99623575" in first.out
    # It only asks whether each raw key changed, a second apart on each host
    assert second.out.endswith(
        ": succeeded, started 2026-11-01T02:00:03Z,"
        " ended 2026-11-01T02:00:06Z\nnothing to do\n"
    )
    assert len(routes.downloads()) == fetched
    after = _plan(machine=machine, options=[])
    assert {each.state for each in after.keys} == {"current"}


def test_plan_changes_nothing(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    done = said(argv=["plan"], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert done.out.startswith("planned at 2026-11-01T02:00:00Z\nasset")
    assert "land_registry.price_paid      2013  missing" in done.out
    assert not (tmp_path / "space").exists()


def test_plan_judges_what_readers_see_by_the_ledger_export_alone(
    tmp_path: Path,
) -> None:
    # As the console must, so fryer plan and the Plan page show one plan: with
    # the store's snapshots gone, the export still says every key is current
    machine = _machine(tmp_path=tmp_path, routes=served_fixture())
    said(argv=["run"], machine=machine)
    shutil.rmtree(tmp_path / "space" / ACCESS_CLASS / MANIFESTS)
    (tmp_path / "space" / ACCESS_CLASS / CURRENT).unlink()

    after = _plan(machine=machine, options=[])

    assert {each.state for each in after.keys} == {"current"}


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


def _results(*, done: Said) -> list[tuple[str, str, StepOutcome]]:
    return [
        (each.asset, each.key, each.outcome)
        for each in RunOutput.model_validate_json(done.out).results
    ]


def test_a_backfill_does_only_what_was_asked(tmp_path: Path) -> None:
    routes = served_fixture()
    machine = _machine(tmp_path=tmp_path, routes=routes)

    done = said(
        argv=["backfill", "--json", "--asset", SALES, "--from", "2013", "--to", "2013"],
        machine=machine,
    )

    assert done.status == ExitStatus.SUCCEEDED
    # The table key asked for, with the raw key it reads, and nothing else
    assert _results(done=done) == [
        (RAW, "2013", StepOutcome.SUCCEEDED),
        (SALES, "2013", StepOutcome.SUCCEEDED),
    ]
    fetched = [place for place in routes.places() if "/pp-" in place]
    assert fetched
    assert all(place.endswith("/pp-2013.csv") for place in fetched)
    after = _reasons(plan=_plan(machine=machine, options=[]))
    assert after[RAW, "2024"] == "not fetched yet"
    assert after[SALES, "2024"] == "not built yet"


def test_a_backfill_of_raw_alone_builds_nothing_from_it(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=served_fixture())

    done = said(argv=["backfill", "--json", "--asset", RAW], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert _results(done=done) == [
        (RAW, "2024", StepOutcome.SUCCEEDED),
        (RAW, "2013", StepOutcome.SUCCEEDED),
    ]


def test_plan_shows_what_a_backfill_would_leave_out(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    planned = _plan(machine=machine, options=["--asset", SALES, "--to", "2013"])

    reasons = _reasons(plan=planned)
    assert reasons[RAW, "2013"] == "not fetched yet"
    assert reasons[SALES, "2013"] == "not built yet"
    assert reasons[RAW, "2024"] == "not fetched yet; left out, as not asked for"
    assert reasons[SALES, "2024"] == "not built yet; left out, as not asked for"


def test_plan_shows_what_a_backfill_holds_back_with_a_key_past_its_budget(
    tmp_path: Path,
) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    planned = _plan(
        machine=machine,
        options=["--asset", SALES, "--from", "2013", "--to", "2013", "--max-keys", "1"],
    )

    reasons = _reasons(plan=planned)
    assert reasons[SALES, "2013"] == (
        "not built yet; left for a later run,"
        " past the run's key budget with what it waits for"
    )
    assert reasons[RAW, "2013"] == (
        f"not fetched yet; left for a later run with {SALES} 2013, which waits for it"
    )
    assert reasons[RAW, "2024"] == "not fetched yet; left out, as not asked for"


def test_a_backfill_takes_its_budget_from_its_options(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=served_fixture())

    done = said(argv=["backfill", "--json", "--max-keys", "2"], machine=machine)

    assert _results(done=done) == [
        (RAW, "2024", StepOutcome.SUCCEEDED),
        (SALES, "2024", StepOutcome.SUCCEEDED),
    ]


def test_a_backfill_has_a_larger_budget_than_a_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    with pytest.raises(SystemExit):
        said(argv=["backfill", "--help"], machine=machine)

    assert f"(default {BACKFILL.keys})" in capsys.readouterr().out
    assert BACKFILL.keys > DAILY.keys
    assert BACKFILL.bytes > DAILY.bytes
    assert BACKFILL.duration > DAILY.duration


def test_a_backfill_with_a_failed_key_exits_as_a_run_does(tmp_path: Path) -> None:
    routes = fixture_routes(files={"2013": NOT_FOUND})
    machine = _machine(tmp_path=tmp_path, routes=routes)

    done = said(
        argv=["backfill", "--json", "--from", "2013", "--to", "2013"], machine=machine
    )

    assert done.status == ExitStatus.FAILED
    assert _results(done=done) == [
        (RAW, "2013", StepOutcome.FAILED),
        (SALES, "2013", StepOutcome.SKIPPED),
    ]


def test_a_range_ending_in_the_period_it_starts_in_is_asked_for(
    tmp_path: Path,
) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    planned = _plan(machine=machine, options=["--from", "2013-06", "--to", "2013"])

    assert _reasons(plan=planned)[RAW, "2013"] == "not fetched yet"


@pytest.mark.parametrize("command", ["plan", "backfill"])
@pytest.mark.parametrize(
    ("options", "refusal"),
    [
        (["--asset", "nowhere.sales"], "no asset is named nowhere.sales"),
        (
            ["--asset", SALES, "--asset", "a.b", "--asset", "raw.c.d"],
            "no asset is named a.b, raw.c.d",
        ),
        (
            ["--from", "2024", "--to", "2013"],
            "the first key asked for, 2024, comes after the last, 2013",
        ),
    ],
)
def test_a_filter_that_asks_for_nothing_there_is_refused(
    tmp_path: Path, command: str, options: list[str], refusal: str
) -> None:
    routes = served_fixture()
    machine = _machine(tmp_path=tmp_path, routes=routes)

    done = said(argv=[command, *options], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err == f"fryer {command}: {refusal}\n"
    assert routes.seen == []
    assert not (tmp_path / "space").exists()


@pytest.mark.parametrize(
    ("option", "value", "refusal"),
    [
        ("--asset", "Not A Name", "'Not A Name' is not an asset's name"),
        ("--asset", "raw.", "'raw.' is not an asset's name"),
        ("--from", "", "'' is not a period"),
        ("--to", "", "'' is not a period"),
        # Part of a month, which a prefix would read as October to December
        ("--from", "2013-1", "'2013-1' is not a period"),
        ("--to", "all", "'all' is not a period"),
    ],
)
def test_a_filter_that_is_not_one_is_refused(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    option: str,
    value: str,
    refusal: str,
) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    with pytest.raises(SystemExit) as raised:
        said(argv=["backfill", option, value], machine=machine)

    assert raised.value.code == 2  # noqa: PLR2004 - argparse's own status
    assert refusal in capsys.readouterr().err
    assert not (tmp_path / "space").exists()


def test_a_run_takes_no_filter(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # A filtered run is a backfill, and says so
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    with pytest.raises(SystemExit):
        said(argv=["run", "--asset", SALES], machine=machine)

    assert "unrecognized arguments: --asset" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("option", "value", "refusal"),
    [
        ("--max-keys", "many", "'many' is not a whole number"),
        ("--max-bytes", "-1", "-1 is below zero"),
        ("--max-minutes", "1.5", "'1.5' is not a whole number"),
        (
            "--max-minutes",
            "1440000000000",
            "1440000000000 is more minutes than a budget can hold, 1,439,999,999,999",
        ),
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


@pytest.mark.parametrize("command", ["plan", "status", "ui"])
def test_plan_status_and_the_console_need_the_space_a_run_writes_to(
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


def test_a_committed_waiver_releases_a_held_key_on_the_next_run(
    tmp_path: Path,
) -> None:
    refund = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"-5"', 1)
    files = {
        key: Reply(status=200, headers={"content-type": CSV}, body=body)
        for key, body in (("2013", FIXTURES["2013"].read_bytes()), ("2024", refund))
    }
    machine = _machine(tmp_path=tmp_path, routes=fixture_routes(files=files))
    first = RunOutput.model_validate_json(
        said(argv=["run", "--json"], machine=machine).out
    )
    (held,) = [each for each in first.results if isinstance(each, Held)]
    (check,) = held.failed_checks
    waivers = tmp_path / "waivers.toml"
    waivers.write_text(
        "[[waivers]]\n"
        f'asset = "{SALES}"\n'
        'key = "2024"\n'
        f'content_hash = "{held.content_hash}"\n'
        f'validator = "{check.validator}"\n'
        f'column_name = "{check.column_name}"\n'
        f"measured = {json.dumps(check.measured)}\n"
        'reason = "a refund, checked against the source"\n',
        encoding="utf-8",
    )

    done = said(argv=["run", "--json"], machine=replace(machine, waivers=waivers))

    assert done.status == ExitStatus.SUCCEEDED
    output = RunOutput.model_validate_json(done.out)
    assert [(each.asset, each.key, each.outcome) for each in output.results] == [
        (SALES, "2024", StepOutcome.SUCCEEDED)
    ]


def test_waivers_that_do_not_load_refuse_the_run_with_nothing_written(
    tmp_path: Path,
) -> None:
    waivers = tmp_path / "waivers.toml"
    waivers.write_text('[[waivers]]\nasset = "example.sales"\n', encoding="utf-8")
    routes = served_fixture()
    machine = replace(_machine(tmp_path=tmp_path, routes=routes), waivers=waivers)

    done = said(argv=["run"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.err.startswith(f"fryer run: {waivers}:")
    assert routes.seen == []
    assert not (tmp_path / "space").exists()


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


@pytest.mark.parametrize("argv", [["run"], ["backfill", "--asset", RAW]])
def test_a_run_without_headroom_is_refused_with_its_own_exit(
    tmp_path: Path, argv: list[str]
) -> None:
    routes = served_fixture()
    machine = replace(
        _machine(tmp_path=tmp_path, routes=routes),
        free_space=FreeBytes(free=HEADROOM - 1),
    )

    done = said(argv=[*argv, "--json"], machine=machine)

    assert done.status == ExitStatus.NO_HEADROOM
    assert done.err.startswith(f"fryer {argv[0]}: only 999,999 bytes are free at")
    assert done.out == ""
    assert routes.seen == []


def test_plan_and_status_need_no_headroom(tmp_path: Path) -> None:
    # They write nothing, so a full disk does not stop a person looking
    machine = replace(
        _machine(tmp_path=tmp_path, routes=Routes(replies={})),
        free_space=FreeBytes(free=0),
    )

    assert said(argv=["plan"], machine=machine).status == ExitStatus.SUCCEEDED
    assert said(argv=["status"], machine=machine).status == ExitStatus.SUCCEEDED


def test_a_malformed_headroom_refuses_every_command(tmp_path: Path) -> None:
    # As any malformed setting does, so a typo shows before the night's run
    machine = fixture_machine(
        folder=tmp_path,
        environ={**in_space(folder=tmp_path), "FRYER_MIN_FREE_BYTES": "50GB"},
        sleep=sleeper(),
        routes=Routes(replies={}),
    )

    for command in ("plan", "status"):
        done = said(argv=[command], machine=machine)
        assert done.status == ExitStatus.REFUSED
        assert f"fryer {command}: FRYER_MIN_FREE_BYTES must be" in done.err
        assert "'50GB'" in done.err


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
        proof_kind=None,
        proof_keys=None,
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
        " but the ledger records no check that failed unwaived\n"
    )


def test_code_that_cannot_be_hashed_is_refused(tmp_path: Path) -> None:
    source = tmp_path / "src"
    shutil.copytree(CODE.source, source)
    compiled = source / "fryer" / "fetch" / f"http_file{EXTENSION_SUFFIXES[0]}"
    compiled.write_bytes(b"")
    machine = replace(
        _machine(tmp_path=tmp_path, routes=Routes(replies={})),
        code=lambda: CODE.model_copy(update={"source": source}),
    )

    done = said(argv=["plan"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err == (
        "fryer plan: fryer.fetch.http_file has a compiled extension beside its"
        " source; remove it\n"
    )


def test_keys_no_runner_lists_yet_are_refused(tmp_path: Path) -> None:
    routes = served_fixture()
    machine = _machine(tmp_path=tmp_path, routes=routes)
    declaration = machine.datasets / f"{SALES}.toml"
    text = declaration.read_text(encoding="utf-8")
    keys = text[text.index("[keys]") : text.index("[table]")]
    declaration.write_text(
        text.replace(keys, '[keys]\nkind = "collected"\nwindow = "day"\n\n'),
        encoding="utf-8",
    )

    done = said(argv=["plan"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err == (
        f"fryer plan: {RAW} collects its keys, which are listed from step 15.1\n"
    )
    assert routes.seen == []


@pytest.mark.parametrize(
    "argv", [["plan"], ["status"], ["verify", str(SECOND)]], ids=lambda argv: argv[0]
)
def test_an_export_that_cannot_be_read_is_refused(
    tmp_path: Path, argv: list[str]
) -> None:
    root = tmp_path / "space" / ACCESS_CLASS
    ledger = Ledger(folder=tmp_path / "ledger")
    ledger.record(rows=[row for table in sample_rows().values() for row in table])
    ledger.export(root=root, run=SECOND)
    export = current_export(root=root)
    # Exports are written read-only; only a damaged one lacks a table
    export.chmod(0o700)
    (export / f"{Table.FETCHES}.parquet").unlink()
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    done = said(argv=argv, machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.out == ""
    assert done.err.startswith(
        f"fryer {argv[0]}: {export} is not a ledger export:\n  no table fetches\n"
    )


@pytest.mark.parametrize("command", ["plan", "status"])
def test_an_export_written_before_a_list_grew_is_read_as_today(
    tmp_path: Path, command: str
) -> None:
    root = tmp_path / "space" / ACCESS_CLASS
    ledger = Ledger(folder=tmp_path / "ledger")
    ledger.record(rows=[row for table in sample_rows().values() for row in table])
    ledger.export(root=root, run=SECOND)
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))
    today = said(argv=[command], machine=machine)

    written_before(path=current_export(root=root))
    older = said(argv=[command], machine=machine)

    assert today.status == older.status == ExitStatus.SUCCEEDED
    assert older == today


def test_each_exit_status_is_its_own() -> None:
    # A scheduler reads these; 1 is Python's for a fault, 2 argparse's
    assert [int(each) for each in ExitStatus] == [0, 3, 4, 5, 6, 7]


def test_status_in_a_space_never_run_in(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path, routes=Routes(replies={}))

    done = said(argv=["status"], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert done.out == (
        "checked at 2026-11-01T02:00:00Z\nno run yet\n\nheld\nnone\n\nheld assets\n"
        "none\n\nfreshness\nnone\n"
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


def test_a_plan_against_a_commit_reads_no_space(tmp_path: Path) -> None:
    machine = against_machine(folder=tmp_path / "against")
    # No FRYER_PATH_WRITE: CI has no space to read
    done = said(
        argv=["plan", "--against", "main"], machine=replace(machine, environ={})
    )

    assert done.status == ExitStatus.SUCCEEDED, done.err
    lines = [" ".join(line.split()) for line in done.out.splitlines()]
    assert lines[0] == f"{'0' * 12} against main ({'1' * 12})"
    assert lines[2].startswith(
        "land_registry.price_paid promote full every_key config changed;"
    )
    assert lines[-1] == "1 of 4 assets unchanged"


def test_a_plan_against_takes_no_filter(tmp_path: Path) -> None:
    machine = against_machine(folder=tmp_path / "against")

    done = said(argv=["plan", "--against", "main", "--asset", SALES], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.err == (
        "fryer plan: --against reports every asset, so it takes no --asset, --from"
        " or --to\n"
    )


def test_a_plan_against_a_ref_that_is_no_commit_is_refused(tmp_path: Path) -> None:
    machine = against_machine(folder=tmp_path / "against")

    done = said(argv=["plan", "--against", "nowhere"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert done.err == "fryer plan: nowhere is not a commit\n"


def test_a_plan_against_declarations_that_no_longer_load_is_refused(
    tmp_path: Path,
) -> None:
    machine = against_machine(folder=tmp_path / "against")
    (tmp_path / "against" / "main" / "broken.toml").write_text(
        "name = 1\n", encoding="utf-8"
    )

    done = said(argv=["plan", "--against", "main"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert "the declarations at main do not load as declared now:" in done.err
