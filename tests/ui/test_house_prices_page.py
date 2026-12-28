import html
import json
import shutil
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import pytest

from fryer.cli.checkout import DATASETS
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui.areas import OUTLINES, REGIONS
from fryer.ui.house_prices import BY_BAND, BY_REGION, YearInNumbers
from fryer.ui.house_prices_page import (
    TITLE,
    HousePrices,
    house_prices,
    house_prices_page,
    outside_text,
    region_picker,
    registered_so_far,
    year_picker,
    year_text,
)
from fryer.ui.published import Outcome
from fryer.ui.snapshot import newest_snapshot, published
from tests.cli.fixture import SALES
from tests.ui.house_prices_space import SOLD, house_prices_space
from tests.ui.space import Page, page_text, read, sample_space
from tests.ui.test_dashboard import Address

if TYPE_CHECKING:
    from pathlib import Path

    import marimo as mo

# The newest year of the examples' sales, which the page opens on
NEWEST = max(SOLD)
# The region the directory example places English postcodes in, whose code
# sorts before England and Wales's name
PLACED = "E12999001"
# What marimo writes each chart's Vega-Lite spec into, as a JSON string of it
SPEC = "data-data='"


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return house_prices_space(folder=tmp_path_factory.mktemp("house_prices"))


def _numbers(*, median_before: int | None) -> YearInNumbers:
    return YearInNumbers(
        year=2024,
        sales=1_200,
        additional=300,
        median=250_000,
        median_before=median_before,
        mean=275_000.5,
        new_share=0.125,
    )


def _drawn(*, house: HousePrices | None, asked: Address) -> mo.Html:
    return house_prices_page(
        house=house,
        region=region_picker(house=house, params=asked),
        year=year_picker(house=house, params=asked),
    )


def _specs(*, drawn: mo.Html) -> dict[str, dict[str, Any]]:
    # Each chart's spec by its title, read from the page as marimo writes it,
    # each quote within the attribute escaped
    chunks = drawn.text.split(SPEC)[1:]
    specs = [
        json.loads(json.loads(html.unescape(chunk.partition("'")[0])))
        for chunk in chunks
    ]
    return {spec["title"]["text"]: spec for spec in specs}


def test_a_space_without_the_aggregates_has_no_house_prices(tmp_path: Path) -> None:
    # The sample export publishes sales, but neither aggregate
    house = house_prices(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(drawn=house_prices_page(house=house, region=None, year=None))

    assert house is None
    assert f"No house prices are published yet: they need {BY_REGION}" in page


def test_a_space_no_run_has_published_has_no_house_prices(tmp_path: Path) -> None:
    assert house_prices(root=tmp_path, datasets=DATASETS) is None
    assert region_picker(house=None, params=Address()) is None
    assert year_picker(house=None, params=Address()) is None


def test_the_regions_and_years_are_picked_from_what_is_published(
    space: Path,
) -> None:
    house = house_prices(root=space, datasets=DATASETS)

    region = region_picker(house=house, params=Address())
    year = year_picker(house=house, params=Address())

    assert region is not None
    assert year is not None
    # The directory example's English postcodes are in a synthetic region
    assert region.options == {
        "England and Wales": "K04000001",
        "E12999001": "E12999001",
        "Wales": "W92000004",
    }
    assert list(year.options) == sorted(SOLD, reverse=True)
    assert (region.value, year.value) == ("K04000001", NEWEST)


def test_the_page_sums_up_the_year_picked_from_the_aggregates(space: Path) -> None:
    house = house_prices(root=space, datasets=DATASETS)

    page = read(
        drawn=_drawn(house=house, asked=Address(region="W92000004", year="2021"))
    )

    assert house is not None
    assert "<h2" in page
    assert "Wales in 2021" in page
    assert "standard sales were registered" in page
    assert f"<code>{BY_BAND}</code>: 2 keys, 2021 to 2022" in page
    assert f"<code>{REGIONS}</code>: 2 keys, BSC to BUC" in page
    # The map's own spec, and its numbers below it
    assert "Median price by region in 2021" in page
    assert "Contains OS data" in page
    assert "Checked against published work" in page
    assert page.count(f"<td>{Outcome.NOT_PUBLISHED}</td>") == len(house.compared)
    assert "Licence: OGL-3.0." in page


@pytest.mark.parametrize(
    ("median_before", "said"),
    [
        (None, "in the first year of sales here, 2024"),
        (250_000, "as in 2023"),
        (200_000, "25.0% above 2023's"),
        (312_500, "20.0% below 2023's"),
    ],
)
def test_a_year_s_median_is_set_against_the_year_before(
    median_before: int | None, said: str
) -> None:
    text = year_text(
        numbers=_numbers(median_before=median_before),
        named="London",
        year=2024,
        newest=2025,
    )

    assert f"up to £250,000, {said}." in text
    assert "## London in 2024\n\n1,200 standard sales were registered." in text
    assert "£275,000, and 12.5% of them were new builds. 300 more" in text


@pytest.mark.parametrize(
    ("median_before", "said"),
    [
        (None, "in the first year of sales here, 2024"),
        (250_000, "as in 2023 so far"),
        (200_000, "25.0% above 2023's so far"),
    ],
)
def test_the_newest_year_is_said_to_hold_only_the_sales_registered_so_far(
    median_before: int | None, said: str
) -> None:
    text = year_text(
        numbers=_numbers(median_before=median_before),
        named="London",
        year=2024,
        newest=2024,
    )

    assert (
        "1,200 standard sales have been registered:"
        f" {registered_so_far(newest=2024)}." in text
    )
    assert f"up to £250,000, {said}." in text


def test_the_newest_year_is_said_to_lack_late_sales_and_the_year_before_too() -> None:
    # Land Registry registers a sale weeks or months after it, so late ones
    # reach back past January
    assert registered_so_far(newest=2026) == (
        "2026 holds only the sales registered so far, and 2025 may still gain some"
    )


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.HOUSE_PRICES, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert f"England and Wales in {NEWEST}" in text


def test_a_year_without_standard_sales_in_the_region_says_so() -> None:
    text = year_text(numbers=None, named="Wales", year=2024, newest=2024)

    assert text == "## Wales in 2024\n\nNo standard sale of 2024 is published here."


def test_the_sales_no_region_counts_are_said_to_count_in_england_and_wales() -> None:
    assert outside_text(sales=1_234) == (
        "1,234 standard sales the postcode directory places outside England and"
        " Wales count in England and Wales's figures, but in no region's."
    )


def test_the_yearly_medians_keep_their_colours_and_say_the_newest_is_partial(
    space: Path,
) -> None:
    house = house_prices(root=space, datasets=DATASETS)

    specs = _specs(drawn=_drawn(house=house, asked=Address(region=PLACED)))

    yearly = specs["Median price each year"]
    assert yearly["encoding"]["color"]["scale"]["domain"] == [
        "England and Wales",
        PLACED,
    ]
    said = registered_so_far(newest=int(NEWEST))
    assert yearly["title"]["subtitle"].endswith(f"; {said}")
    assert (
        f"; {said}, new builds most of all"
        in (specs["Mean price each month"]["title"]["subtitle"])
    )


@pytest.mark.parametrize(("year", "partial"), [(NEWEST, True), (min(SOLD), False)])
def test_the_map_and_the_bands_of_the_newest_year_say_it_is_partial(
    space: Path, year: str, *, partial: bool
) -> None:
    house = house_prices(root=space, datasets=DATASETS)

    specs = _specs(drawn=_drawn(house=house, asked=Address(year=year)))

    said = registered_so_far(newest=int(NEWEST))
    for title in (f"Median price by region in {year}", f"Prices paid in {year}"):
        assert specs[title]["title"]["subtitle"].endswith(f"; {said}") is partial


def test_the_page_reads_the_aggregates_and_never_the_sales_they_count(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of what the page does not show,
    # the sales and the directory among them, so a read of any would fail
    found = exported(root=space)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    shown = {
        content
        for asset in (BY_REGION, BY_BAND, REGIONS)
        for content in snapshot.keys[asset].values()
    }
    unshown = {
        content for keys in snapshot.keys.values() for content in keys.values()
    } - shown
    root = shutil.copytree(
        space,
        tmp_path / "space",
        symlinks=True,
        ignore=shutil.ignore_patterns(*unshown),
    )
    with pytest.raises(StoreError):
        published(root=root, exported=found, snapshot=snapshot, asset=SALES)

    page = read(
        drawn=_drawn(house=house_prices(root=root, datasets=DATASETS), asked=Address())
    )

    assert f"England and Wales in {NEWEST}" in page
    assert "Median price by region" in page


def test_a_snapshot_without_the_outlines_draws_no_map(space: Path) -> None:
    house = house_prices(root=space, datasets=DATASETS)
    assert house is not None
    unoutlined = replace(house, outlines=None, areas=None)

    page = read(drawn=_drawn(house=unoutlined, asked=Address()))

    assert f"the snapshot holds no {REGIONS} {OUTLINES} to outline them" in page
