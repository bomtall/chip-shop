from dataclasses import replace
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.ui import world as w
from fryer.ui.published import Outcome
from fryer.ui.world_page import (
    NO_MAP,
    TITLE,
    World,
    numbers_text,
    place_picker,
    world,
    world_page,
    year_picker,
)
from tests.ui.international_space import world_space
from tests.ui.space import Page, page_text, read, sample_space
from tests.ui.test_dashboard import Address
from tests.ui.test_world import DEVELOPMENT, HEALTH, emissions_frame

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return world_space(folder=tmp_path_factory.mktemp("world"))


@pytest.fixture(scope="module")
def panels(space: Path) -> World:
    found = world(root=space, datasets=DATASETS)
    assert found is not None
    return found


def _drawn(*, panels: World, asked: Address) -> str:
    return read(
        drawn=world_page(
            world=panels,
            place=place_picker(world=panels, params=asked),
            year=year_picker(world=panels, params=asked),
        )
    )


def test_a_space_without_the_panels_has_no_world(tmp_path: Path) -> None:
    # The sample export publishes none of them
    found = world(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(drawn=world_page(world=found, place=None, year=None))

    assert found is None
    assert f"No world panels are published yet: they need {w.DEVELOPMENT}" in page


def test_a_space_no_run_has_published_has_no_world(tmp_path: Path) -> None:
    assert world(root=tmp_path, datasets=DATASETS) is None
    assert place_picker(world=None, params=Address()) is None
    assert year_picker(world=None, params=Address()) is None


def test_the_places_and_years_are_picked_from_what_is_published(
    panels: World,
) -> None:
    place = place_picker(world=panels, params=Address())
    year = year_picker(world=panels, params=Address())

    assert place is not None
    assert year is not None
    assert next(iter(place.options)) == w.WORLD_NAME
    assert "Synthetic Economy A" in place.options
    assert (place.value, year.value) == (w.WORLD, "2024")


def test_no_year_of_both_life_and_income_has_no_year_to_pick(panels: World) -> None:
    assert year_picker(world=replace(panels, years=()), params=Address()) is None


def test_the_page_draws_every_section_from_the_panels(panels: World) -> None:
    page = _drawn(panels=panels, asked=Address(place="QMA", year="2024"))

    assert "Synthetic Economy A in 2024" in page
    assert f"<code>{w.HEALTH}</code>: key all" in page
    assert "Life expectancy against GDP per head in 2024" in page
    assert "How far apart incomes are" in page
    assert "Furthest from the target in 2024" in page
    assert "Years in ill health in Synthetic Economy A" in page
    assert NO_MAP in page
    # The examples hold the rows each figure is of, at the figure published
    assert page.count(f"<td>{Outcome.WITHIN}</td>") == len(panels.compared)
    assert "WHO's terms of use" in page


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.WORLD, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert "World in 2024" in text


def test_a_year_in_numbers_says_what_it_has() -> None:
    numbers = w.InNumbers(
        name="Synthetic",
        year=2024,
        life_expectancy=70.25,
        gdp_per_head=1_234.5,
        fertility_rate=None,
        electricity_access=50.0,
        extreme_poverty=10.0,
        poverty_year=2022,
    )

    text = numbers_text(numbers=numbers)

    assert text.startswith("## Synthetic in 2024")
    assert "life expectancy at birth was 70.2 years, GDP per head was 1,234" in text
    assert "50.0% had electricity. 10.0% lived on less than $3 a day in 2022" in text


def test_a_year_without_figures_says_so() -> None:
    numbers = w.InNumbers(
        name="Synthetic",
        year=1960,
        life_expectancy=None,
        gdp_per_head=None,
        fertility_rate=None,
        electricity_access=None,
        extreme_poverty=None,
        poverty_year=None,
    )

    assert numbers_text(numbers=numbers).endswith(
        "No figure of 1960 is published here."
    )


def _with(*, panels: World, **frames: pl.LazyFrame) -> World:
    # The panels as published, but for the frames given
    return replace(
        panels,
        **{
            name: replace(getattr(panels, name), frame=frame)
            for name, frame in frames.items()
        },
    )


def test_the_target_s_progress_and_the_decoupled_are_told_where_held(
    panels: World,
) -> None:
    first, last = 2007, 2022
    emissions = emissions_frame(
        rows=[
            ("Falling", False, first, 100, 50.0, 60.0, 2_000_000),
            ("Falling", False, last, 150, 40.0, 50.0, 2_000_000),
        ]
    )
    shown = _with(panels=panels, health=HEALTH, emissions=emissions)

    page = _drawn(panels=shown, asked=Address(place="WLD", year="2024"))

    assert "In 2024, 2 of the 3 countries WHO gives a rate for" in page
    assert f"From {first} to {last}, 1 of 1 countries" in page
    assert "1 of the 1 with that figure did" in page


def test_too_few_countries_fit_no_curve(panels: World) -> None:
    few = DEVELOPMENT.filter(pl.col("economy_code").is_in(["1W", "QM"]))

    page = _drawn(panels=_with(panels=panels, development=few), asked=Address())

    assert "Too few countries have both figures this year" in page


def test_without_child_mortality_or_healthy_life_nothing_is_said_of_them(
    panels: World,
) -> None:
    empty = HEALTH.filter(pl.lit(value=False))

    page = _drawn(panels=_with(panels=panels, health=empty), asked=Address())

    assert "Furthest from the target" not in page
    assert "WHO gives no healthy life expectancy for World" in page
    assert "No country here has both GDP and emissions 15 years apart" in page
