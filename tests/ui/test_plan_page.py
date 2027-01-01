from typing import TYPE_CHECKING

from fryer.cli.commands import planned
from fryer.cli.main import DAILY
from fryer.cli.tables import timestamp
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import PlanOutput
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui.html import html_table
from fryer.ui.plan_page import keys_table, plan_page, states
from tests.cli.fixture import (
    CSV,
    FIXTURES,
    fixture_machine,
    fixture_routes,
    in_space,
    said,
)
from tests.fetch.local import NOT_FOUND, Reply, sleeper
from tests.ui.space import Page, page_text

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

    from fryer.cli.machine import Machine


def _failed_once(*, tmp_path: Path) -> Machine:
    # A night that built 2013 and could not fetch 2024, so the plan holds
    # both a current key and one to try again
    served = Reply(
        status=200, headers={"content-type": CSV}, body=FIXTURES["2013"].read_bytes()
    )
    machine = fixture_machine(
        folder=tmp_path,
        environ=in_space(folder=tmp_path),
        sleep=sleeper(),
        routes=fixture_routes(files={"2013": served, "2024": NOT_FOUND}),
    )
    said(argv=["run"], machine=machine)
    return machine


def _root(*, tmp_path: Path) -> Path:
    return tmp_path / "space" / ACCESS_CLASS


def test_the_page_shows_every_key_of_the_plan_fryer_plan_shows(
    tmp_path: Path,
) -> None:
    machine = _failed_once(tmp_path=tmp_path)
    shown = PlanOutput.model_validate_json(
        said(argv=["plan", "--json"], machine=machine).out
    )

    root = _root(tmp_path=tmp_path)
    text = plan_page(root=root, machine=machine).text
    plan = planned(machine=machine, root=root, budget=DAILY, asked=EVERY_KEY)

    assert f"planned at {timestamp(at=shown.planned_at)}" in text
    # The failed key waits out its backoff, and what it builds waits for it
    assert "it works on 0 of 4 keys" in text
    assert keys_table(plan=plan) in text
    assert [
        (each.asset, each.key, each.state, each.reason) for each in plan.output.keys
    ] == [(each.asset, each.key, each.state, each.reason) for each in shown.keys]


def test_the_page_counts_the_keys_in_each_state(tmp_path: Path) -> None:
    machine = _failed_once(tmp_path=tmp_path)
    plan = planned(
        machine=machine,
        root=_root(tmp_path=tmp_path),
        budget=DAILY,
        asked=EVERY_KEY,
    )

    assert states(keys=plan.output.keys) == html_table(
        header=("State", "Keys"),
        rows=[("missing", "1"), ("failed", "1"), ("current", "2")],
    )


def test_the_console_page_plans_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # From this checkout, as fryer plan runs here
    text = page_text(page=Page.PLAN, root=tmp_path / "open", monkeypatch=monkeypatch)

    assert "<td>raw.land_registry.price_paid</td>" in text
