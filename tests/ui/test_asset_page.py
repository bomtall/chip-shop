from typing import TYPE_CHECKING

from fryer.cli.commands import planned
from fryer.cli.machine import production_machine
from fryer.cli.main import DAILY
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import KeyState, PlannedKey, PlanOutput
from fryer.store.exported import exported
from fryer.store.interface import KeyRef
from fryer.ui.asset import ProfilePoint, asset_names
from fryer.ui.asset_page import (
    AssetChoice,
    asset_choice,
    asset_page,
    asset_picker,
    keys_table,
    profile_table,
)
from fryer.ui.html import html_table
from tests.store.sample_export import (
    FIRST,
    RAW,
    RAW_2024,
    RAW_2025,
    SALES,
    SALES_2024,
    SECOND,
)
from tests.ui.asset_space import PLANNED, asset_space, unreadable_space
from tests.ui.space import Page, page_text, read

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

CHOICE = AssetChoice(plan=PLANNED, assets=(SALES, RAW))


def test_the_page_shows_the_keys_by_state_the_history_and_the_profile(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=asset_page(root=asset_space(folder=tmp_path), choice=CHOICE, asset=SALES)
    )

    assert f"Asset <code>{SALES}</code>" in text
    assert "planned at 2026-11-03T02:00:00Z" in text
    assert (
        "<tr><td>missing</td><td>1</td></tr><tr><td>current</td><td>1</td></tr>" in text
    )
    assert (
        "<tr><td>2024</td><td>current</td><td>up to date</td>"
        f"<td>{SALES_2024}</td></tr>" in text
    )
    assert (
        "<tr><td>2026</td><td>missing</td><td>not built yet</td><td>nothing</td></tr>"
        in text
    )
    assert (
        f"<td>{FIRST}</td><td>2026-11-01T02:10:00Z</td><td>1</td><td>2024</td>" in text
    )
    assert (
        f"<td>{SECOND}</td><td>2026-11-02T02:05:00Z</td><td>2</td><td>2025</td>" in text
    )
    assert "<th>Nulls in price</th><th>Nulls in postcode</th>" in text
    assert f"<tr><td>{FIRST}</td><td>3</td><td>1</td><td>1</td></tr>" in text
    assert f"<tr><td>{SECOND}</td><td>5</td><td>1</td><td></td></tr>" in text


def test_a_raw_asset_shows_its_profile_is_not_stored(tmp_path: Path) -> None:
    text = read(
        drawn=asset_page(root=asset_space(folder=tmp_path), choice=CHOICE, asset=RAW)
    )

    assert f"<tr><td>{FIRST}</td><td>not stored</td></tr>" in text


def test_a_stored_profile_that_does_not_read_back_is_shown_not_raised(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=asset_page(
            root=unreadable_space(folder=tmp_path), choice=CHOICE, asset=SALES
        )
    )

    assert f"<tr><td>{SECOND}</td><td>unreadable</td><td></td><td></td></tr>" in text


def test_a_key_readers_see_that_the_plan_does_not_expect_is_listed(
    tmp_path: Path,
) -> None:
    # The plan expects raw's 2024 alone; readers see its 2025 too
    text = read(
        drawn=asset_page(root=asset_space(folder=tmp_path), choice=CHOICE, asset=RAW)
    )

    assert (
        "<tr><td>current</td><td>1</td></tr><tr><td>not expected</td><td>1</td></tr>"
        in text
    )
    assert (
        f"<tr><td>2024</td><td>current</td><td>up to date</td><td>{RAW_2024}</td></tr>"
        f"<tr><td>2025</td><td>not expected</td><td>the next run does not expect"
        f" it</td><td>{RAW_2025}</td></tr>" in text
    )


def test_an_asset_never_published_says_it_has_no_history(tmp_path: Path) -> None:
    new = PlannedKey(
        asset="synthetic.new",
        key="2024",
        state=KeyState.MISSING,
        reason="not built yet",
        estimated_bytes=None,
    )
    choice = AssetChoice(
        plan=PlanOutput(planned_at=PLANNED.planned_at, keys=(new,)),
        assets=(new.asset,),
    )

    text = read(
        drawn=asset_page(
            root=asset_space(folder=tmp_path), choice=choice, asset=new.asset
        )
    )

    assert "No published snapshot has held it, so it has no profile over time" in text
    assert "<tbody></tbody>" not in text


def test_an_asset_neither_expected_nor_seen_says_it_has_no_keys(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=asset_page(
            root=asset_space(folder=tmp_path), choice=CHOICE, asset="synthetic.gone"
        )
    )

    assert "The next run expects no key of it, and readers see none." in text
    assert "<tbody></tbody>" not in text


def test_a_key_readers_do_not_see_is_shown_as_nothing() -> None:
    assert keys_table(asset=SALES, keys=PLANNED.keys[2:], seen={}) == html_table(
        header=("Key", "State", "Reason", "Readers see"),
        rows=[("2026", "missing", "not built yet", "nothing")],
    )
    assert keys_table(
        asset=SALES,
        keys=PLANNED.keys[1:2],
        seen={KeyRef(asset=SALES, key="2024"): SALES_2024},
    ) == html_table(
        header=("Key", "State", "Reason", "Readers see"),
        rows=[("2024", "current", "up to date", SALES_2024)],
    )


def test_a_large_count_is_written_with_its_thousands() -> None:
    points = [ProfilePoint(run=FIRST, rows=31_166_210, nulls={"price": 1_200})]

    assert profile_table(points=points) == html_table(
        header=("Run", "Rows", "Nulls in price"),
        rows=[(FIRST, "31,166,210", "1,200")],
    )


def test_the_picker_offers_every_asset_and_picks_the_first() -> None:
    picker = asset_picker(choice=CHOICE)

    assert list(picker.options) == [SALES, RAW]
    assert picker.value == SALES


def test_a_space_with_nothing_declared_or_published_says_so(tmp_path: Path) -> None:
    empty = AssetChoice(
        plan=PlanOutput(planned_at=PLANNED.planned_at, keys=()), assets=()
    )
    picker = asset_picker(choice=empty)

    assert picker.options == {}
    assert "No asset is declared or published" in read(
        drawn=asset_page(root=tmp_path / "open", choice=empty, asset=picker.value)
    )


def test_the_plan_is_the_one_the_plan_page_shows_of_every_asset_it_offers(
    tmp_path: Path,
) -> None:
    root = asset_space(folder=tmp_path)
    machine = production_machine()

    choice = asset_choice(root=root, machine=machine)
    plan = planned(machine=machine, root=root, budget=DAILY, asked=EVERY_KEY).output

    assert [(each.asset, each.key, each.state) for each in choice.plan.keys] == [
        (each.asset, each.key, each.state) for each in plan.keys
    ]
    assert choice.assets == asset_names(plan=plan, exported=exported(root=root))


def test_the_console_page_shows_the_first_asset_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Planned from this checkout, as fryer plan runs here
    root = asset_space(folder=tmp_path)
    first = asset_choice(root=root, machine=production_machine()).assets[0]

    text = page_text(page=Page.ASSET, root=root, monkeypatch=monkeypatch)

    assert f"Asset <code>{first}</code>" in text
    assert "History" in text
