from dataclasses import replace
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui import world as w
from fryer.ui.areas import REGIONS
from fryer.ui.published import Outcome
from fryer.ui.snapshot import newest_snapshot, published
from fryer.ui.world_page import (
    ASSETS,
    NO_MAP,
    TITLE,
    World,
    numbers_text,
    place_picker,
    progress_text,
    short_text,
    spread_text,
    world,
    world_page,
    year_picker,
)
from tests.examples.golden import declaration
from tests.ui.dashboard_space import assets_read, without_objects
from tests.ui.international_space import world_space
from tests.ui.space import Page, chart_specs, page_text, read, sample_space
from tests.ui.test_dashboard import Address
from tests.ui.test_world import DEVELOPMENT, HEALTH, NEWEST, emissions_frame

if TYPE_CHECKING:
    from pathlib import Path

    import marimo as mo


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return world_space(folder=tmp_path_factory.mktemp("world"))


@pytest.fixture(scope="module")
def panels(space: Path) -> World:
    found = world(root=space, datasets=DATASETS)
    assert found is not None
    return found


def _drawn(*, panels: World, asked: Address) -> str:
    return read(drawn=_page(panels=panels, asked=asked))


def _page(*, panels: World, asked: Address) -> mo.Html:
    return world_page(
        world=panels,
        place=place_picker(world=panels, params=asked),
        year=year_picker(world=panels, params=asked),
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
    assert "the fertility rate" not in text
    assert "life expectancy at birth was 70.2 years, GDP per head was 1,234" in text
    assert "50.0% had electricity. 10.0% lived on less than $3 a day in 2022" in text


def test_fertility_is_said_as_births_per_woman_at_the_year_s_rates() -> None:
    numbers = w.InNumbers(
        name="Synthetic",
        year=2024,
        life_expectancy=None,
        gdp_per_head=None,
        fertility_rate=2.34,
        electricity_access=None,
        extreme_poverty=None,
        poverty_year=None,
    )

    assert numbers_text(numbers=numbers).endswith(
        "In 2024, the fertility rate was 2.3 births per woman at that year's rates."
    )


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


@pytest.mark.parametrize(("reported", "partial"), [(2, True), (3, False)])
def test_a_newest_year_far_fewer_countries_have_says_so(
    panels: World, reported: int, *, partial: bool
) -> None:
    # The example's countries in 2023 too, and only some of them in 2024
    frame = panels.development.frame
    countries = ["QMA", "QNA", "QPA"][:reported]
    development = pl.concat(
        [
            frame.with_columns(year=pl.lit(2023, dtype=pl.Int64)),
            frame.filter(
                pl.col("grouping") | pl.col("economy_iso3_code").is_in(countries)
            ),
        ]
    )

    drawn = _page(panels=_with(panels=panels, development=development), asked=Address())

    said = short_text(short=w.Short(year=2024, countries=reported, before=3))
    assert (
        f"Figures for 2024 are given for only {reported} countries, against 3 for"
        " 2023." in read(drawn=drawn)
    ) is partial
    subtitle = chart_specs(drawn=drawn)["Life expectancy against GDP per head in 2024"][
        "title"
    ]["subtitle"]
    assert subtitle.endswith(f"; {said}") is partial


def test_a_short_year_says_how_many_countries_have_its_figures() -> None:
    # And no more, as a country may be late or may have stopped reporting
    short = w.Short(year=2024, countries=1_150, before=1_180)

    assert short_text(short=short) == (
        "figures for 2024 are given for only 1,150 countries, against 1,180 for 2023"
    )


def test_a_newest_year_still_being_reported_is_said_and_left_out_of_the_spread(
    panels: World,
) -> None:
    # The example's 2024 as 2023 too, and two of its three countries in 2024
    frame = panels.development.frame.filter(pl.col("year") == NEWEST)
    development = pl.concat(
        [
            frame.with_columns(year=pl.lit(2023, dtype=pl.Int64)),
            frame.filter(
                pl.col("grouping") | pl.col("economy_iso3_code").is_in(["QMA", "QNA"])
            ),
        ]
    )

    drawn = _page(panels=_with(panels=panels, development=development), asked=Address())

    assert (
        "Figures for 2024 are given for only 2 countries, against 3 for 2023, so"
        " 2024 is left out." in read(drawn=drawn)
    )
    spread = chart_specs(drawn=drawn)["How far apart incomes are"]
    drawn_years = spread["datasets"][spread["data"]["name"]]
    assert {row["year"] for row in drawn_years} == {2023}


def test_a_newest_year_of_child_mortality_still_being_reported_is_said(
    panels: World,
) -> None:
    # One country of three has reported 2025
    later = HEALTH.filter(
        pl.col("location_code") == "QMA", pl.col("year") == NEWEST
    ).with_columns(year=pl.lit(NEWEST + 1, dtype=pl.Int64))
    health = pl.concat([HEALTH, later])

    page = _drawn(panels=_with(panels=panels, health=health), asked=Address())

    assert (
        "Figures for 2025 are given for only 1 country, against 3 for 2024, so"
        " 2024 is the newest year counted and ranked." in page
    )
    assert "Furthest from the target in 2024" in page
    assert "In 2024, 2 of the 3 countries WHO gives a rate for" in page


def test_the_spread_is_compared_from_its_first_year_to_its_last() -> None:
    ends = w.SpreadEnds(
        series="Countries", first_year=1990, first=30.25, last_year=2024, last=20.0
    )

    assert spread_text(ends=ends) == (
        "Counting countries, the top tenth's GDP per head was 30.2 times the"
        " bottom tenth's in 1990 and 20.0 times in 2024: the gap narrowed."
    )
    assert spread_text(ends=replace(ends, last=31.0)).endswith("did not narrow.")


def test_a_spread_of_one_year_is_not_compared() -> None:
    ends = w.SpreadEnds(
        series="People", first_year=2024, first=12.0, last_year=2024, last=12.0
    )

    assert spread_text(ends=ends) == (
        "Counting people, the top tenth's GDP per head was 12.0 times the"
        " bottom tenth's in 2024."
    )


def test_progress_needs_no_fall_once_the_target_s_year_is_told() -> None:
    progress = w.Progress(
        year=w.TARGET_YEAR, countries=3, met=2, world=30.0, fallen=0.04, needed=None
    )

    text = progress_text(progress=progress)

    assert text.endswith("fell by 4.0% a year from 2015.")
    assert "would have to fall" not in text


@pytest.mark.parametrize("place", [w.WORLD, "QMA"])
def test_the_world_and_the_target_keep_their_hues_whichever_place_is_picked(
    panels: World, place: str
) -> None:
    drawn = _page(
        panels=_with(panels=panels, health=HEALTH), asked=Address(place=place)
    )

    lines = chart_specs(drawn=drawn)["Deaths before the age of five"]

    domain = lines["encoding"]["color"]["scale"]["domain"]
    assert domain[:2] == [w.WORLD_NAME, w.TARGET]


def test_the_page_reads_its_aggregates_and_never_what_they_are_built_from(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of anything but the three panels,
    # the World Bank's, WHO's and Our World in Data's among them, so a read of
    # any would fail
    root = without_objects(space=space, kept=ASSETS, to=tmp_path / "space")
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    inputs = {each for asset in ASSETS for each in declaration(asset=asset).reads}
    for each in inputs:
        with pytest.raises(StoreError):
            published(root=root, exported=found, snapshot=snapshot, asset=each)

    kept = world(root=root, datasets=DATASETS)

    assert kept is not None
    page = _drawn(panels=kept, asked=Address(place="QMA", year="2024"))
    assert "Synthetic Economy A in 2024" in page
    assert "Life expectancy against GDP per head in 2024" in page
    assert "Furthest from the target in 2024" in page


def test_an_older_year_is_never_said_to_be_short(panels: World) -> None:
    # 2023 has fewer countries than 2022, but 2024 is the newest
    frame = panels.development.frame
    development = pl.concat(
        [
            frame.with_columns(year=pl.lit(2022, dtype=pl.Int64)),
            frame.filter(
                pl.col("grouping") | (pl.col("economy_iso3_code") != "QPA")
            ).with_columns(year=pl.lit(2023, dtype=pl.Int64)),
            frame,
        ]
    )
    shown = replace(
        _with(panels=panels, development=development), years=("2024", "2023")
    )

    drawn = _page(panels=shown, asked=Address(year="2023"))

    curve = chart_specs(drawn=drawn)["Life expectancy against GDP per head in 2023"]
    assert "are given for only" not in curve["title"]["subtitle"]
    assert "Figures for 2023 are given" not in read(drawn=drawn)


def test_the_page_maps_nothing_so_reads_no_outlines(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Through the loader every dashboard shares, as no map is drawn
    asked = assets_read(monkeypatch=monkeypatch)

    read = world(root=space, datasets=DATASETS)

    assert read is not None
    assert asked == list(ASSETS)
    assert REGIONS not in asked
    assert [each.name for each in read.declarations] == list(ASSETS)
