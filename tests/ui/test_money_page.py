from dataclasses import replace
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.derive.money import BIS_EURO_AREA
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui import money as m
from fryer.ui.areas import REGIONS
from fryer.ui.money_page import (
    ASSETS,
    TITLE,
    Money,
    cycle_text,
    cycles_text,
    economy_picker,
    member_picker,
    money,
    money_page,
    property_text,
    spread_text,
    steering_text,
)
from fryer.ui.published import Outcome
from fryer.ui.snapshot import newest_snapshot, published
from tests.examples.golden import declaration
from tests.ui.dashboard_space import assets_read, without_objects
from tests.ui.international_space import money_space
from tests.ui.space import Page, page_text, read, sample_space
from tests.ui.test_dashboard import Address

if TYPE_CHECKING:
    from pathlib import Path

RISE, PEAK, LOWEST = date(2022, 3, 1), date(2023, 7, 1), date(2022, 6, 1)


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return money_space(folder=tmp_path_factory.mktemp("money"))


@pytest.fixture(scope="module")
def panels(space: Path) -> Money:
    found = money(root=space, datasets=DATASETS)
    assert found is not None
    return found


def _drawn(*, panels: Money, asked: Address) -> str:
    return read(
        drawn=money_page(
            money=panels,
            economy=economy_picker(money=panels, params=asked),
            member=member_picker(money=panels, params=asked),
        )
    )


def test_a_space_without_the_panels_has_no_money(tmp_path: Path) -> None:
    found = money(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(drawn=money_page(money=found, economy=None, member=None))

    assert found is None
    assert f"No panels of money are published yet: they need {m.RATES}" in page


def test_a_space_no_run_has_published_has_no_money(tmp_path: Path) -> None:
    assert money(root=tmp_path, datasets=DATASETS) is None
    assert economy_picker(money=None, params=Address()) is None
    assert member_picker(money=None, params=Address()) is None


def test_no_economy_or_member_held_has_none_to_pick(panels: Money) -> None:
    empty = replace(panels, economies={}, members={})

    assert economy_picker(money=empty, params=Address()) is None
    assert member_picker(money=empty, params=Address()) is None


def test_the_economies_and_members_are_picked_from_what_is_published(
    panels: Money,
) -> None:
    economy = economy_picker(money=panels, params=Address())
    member = member_picker(money=panels, params=Address())

    assert economy is not None
    assert member is not None
    assert set(economy.options.values()) == {"ZZA", "ZZC"}
    assert (next(iter(member.options)), member.value) == ("European Union", m.EU)


def test_the_page_draws_every_section_from_the_panels(panels: Money) -> None:
    page = _drawn(panels=panels, asked=Address(economy="ZZA", member="DE"))

    assert "The policy rate of Fixtureland" in page
    assert "Real policy rates in" in page
    assert "Homes' real prices" in page
    assert "Credit-to-GDP gaps in Q2" in page
    assert "Inflation and unemployment in Germany" in page
    assert page.count(f"<td>{Outcome.WITHIN}</td>") == len(panels.compared)
    assert "Licence: CC-BY-4.0." in page


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.MONEY, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text


def test_the_page_reads_its_aggregates_and_never_what_they_are_built_from(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of anything but the three panels,
    # the BIS's and Eurostat's data among them, so a read of any would fail
    root = without_objects(space=space, kept=ASSETS, to=tmp_path / "space")
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    inputs = {each for asset in ASSETS for each in declaration(asset=asset).reads}
    for each in inputs:
        with pytest.raises(StoreError):
            published(root=root, exported=found, snapshot=snapshot, asset=each)

    kept = money(root=root, datasets=DATASETS)

    assert kept is not None
    page = _drawn(panels=kept, asked=Address(economy="ZZA", member="DE"))
    assert "The policy rate of Fixtureland" in page
    assert "Credit-to-GDP gaps in Q2" in page
    assert "Inflation and unemployment in Germany" in page


def test_without_rates_or_credit_gaps_neither_is_ranked(panels: Money) -> None:
    none = pl.lit(value=False)
    shown = replace(
        panels,
        rates=replace(panels.rates, frame=panels.rates.frame.filter(none)),
        property_=replace(
            panels.property_,
            frame=panels.property_.frame.with_columns(credit_gap=pl.lit(None)),
        ),
    )

    page = _drawn(panels=shown, asked=Address())

    assert "had a policy rate below inflation" not in page
    assert "Credit gaps" not in page


def _cycle(**changed: object) -> m.Cycle:
    return replace(
        m.Cycle(
            name="Synthetic",
            low=0.25,
            first_rise=RISE,
            peak=5.25,
            peak_month=PEAK,
            lowest_real=-8.5,
            lowest_real_month=LOWEST,
            latest_month=date(2026, 11, 1),
            latest_real=0.25,
        ),
        **changed,
    )


def test_a_cycle_is_told_from_its_rise_to_its_real_rate_now() -> None:
    text = cycle_text(cycle=_cycle())

    # To hundredths, as a rate set in quarter points is
    assert text == (
        "The policy rate of Synthetic first rose from 0.25% in March 2022 and"
        " peaked at 5.25% in July 2023. Less inflation, it was lowest in June"
        " 2022, at -8.50%, and was 0.25% in November 2026."
    )


@pytest.mark.parametrize(
    ("changed", "ends"),
    [
        ({"latest_real": None}, "at -8.50%."),
        ({"latest_month": LOWEST}, "at -8.50%."),
        ({"lowest_real": None, "lowest_real_month": None}, "in July 2023."),
    ],
)
def test_a_cycle_says_only_the_real_rates_it_has(
    changed: dict[str, object], ends: str
) -> None:
    assert cycle_text(cycle=_cycle(**changed)).endswith(ends)


def test_a_rate_that_never_rose_says_so() -> None:
    text = cycle_text(cycle=_cycle(first_rise=None))

    assert text.startswith(
        "The policy rate of Synthetic has not risen above its low since 2021, 0.25%."
    )


def test_the_euro_area_s_change_of_rate_is_said_wherever_it_is_drawn() -> None:
    said = steering_text(codes=["US", BIS_EURO_AREA])

    assert "deposit facility rate from 18 September 2024" in said
    assert "not a cut" in said
    assert steering_text(codes=["US", "GB"]) == ""


@pytest.mark.parametrize(
    ("leading", "said"),
    [
        (
            ("United States", "Japan"),
            "United States, Japan, then the economies of the longest series, 8 in all",
        ),
        ((), "The economies of the longest series, 8 in all"),
    ],
)
def test_the_property_cycles_drawn_are_said_by_the_rule_that_picks_them(
    leading: tuple[str, ...], said: str
) -> None:
    cycles = m.Cycles(frame=pl.DataFrame(), leading=leading)

    assert cycles_text(cycles=cycles) == said


def test_a_property_cycle_is_told_from_its_peak_with_its_credit_gap() -> None:
    cycle = m.PropertyCycle(
        name="Synthetic",
        peak=150.0,
        peak_quarter=date(2007, 1, 1),
        latest=120.0,
        latest_quarter=date(2024, 4, 1),
        credit_gap=-3.0,
    )

    text = property_text(cycle=cycle, named="Synthetic")

    assert "peaked at 150.0 in Q1 2007, 2010 being 100" in text
    assert "120.0 in Q2 2024, 20.0% below the peak" in text
    # To a tenth, as the BIS says to show the gaps
    assert "3.0 points of GDP below its long-run trend" in text
    assert "3.0 points of GDP above" in property_text(
        cycle=replace(cycle, credit_gap=3.0), named="Synthetic"
    )
    assert "points of GDP" not in property_text(
        cycle=replace(cycle, credit_gap=None), named="Synthetic"
    )
    assert property_text(cycle=None, named="Q Bay") == (
        "The BIS gives no real property prices for Q Bay."
    )


def test_the_euro_area_s_peak_is_told_with_its_members_furthest_apart() -> None:
    spread = m.Spread(
        month=date(2022, 10, 1),
        euro_area=10.6,
        highest="Estonia",
        highest_rate=22.5,
        lowest="France",
        lowest_rate=7.1,
    )

    assert spread_text(spread=spread) == (
        " The euro area's inflation peaked at 10.6% in October 2022, when it was"
        " highest in Estonia, 22.5%, and lowest in France, 7.1%."
    )
    assert spread_text(spread=None) == ""


def test_the_page_maps_nothing_so_reads_no_outlines(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Through the loader every dashboard shares, as no map is drawn
    asked = assets_read(monkeypatch=monkeypatch)

    read = money(root=space, datasets=DATASETS)

    assert read is not None
    assert asked == list(ASSETS)
    assert REGIONS not in asked
    assert [each.name for each in read.declarations] == list(ASSETS)
