from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from fryer.cli.checkout import DATASETS
from fryer.ui.areas import OUTLINES, REGIONS
from fryer.ui.house_prices import BY_BAND, BY_REGION, YearInNumbers
from fryer.ui.house_prices_page import (
    TITLE,
    house_prices,
    house_prices_page,
    region_picker,
    year_picker,
    year_text,
)
from fryer.ui.published import Outcome
from tests.ui.house_prices_space import SOLD, house_prices_space
from tests.ui.space import Page, page_text, read, sample_space
from tests.ui.test_dashboard import Address

if TYPE_CHECKING:
    from pathlib import Path

# The newest year of the examples' sales, which the page sums up first
NEWEST = max(SOLD)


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
    asked = Address(region="W92000004", year="2021")
    region = region_picker(house=house, params=asked)
    year = year_picker(house=house, params=asked)

    page = read(drawn=house_prices_page(house=house, region=region, year=year))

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
        numbers=_numbers(median_before=median_before), named="London", year=2024
    )

    assert f"up to £250,000, {said}." in text
    assert "## London in 2024" in text
    assert "1,200 standard sales" in text
    assert "£275,000, and 12.5% of them were new builds. 300 more" in text


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.HOUSE_PRICES, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert f"England and Wales in {NEWEST}" in text


def test_a_year_without_standard_sales_in_the_region_says_so() -> None:
    text = year_text(numbers=None, named="Scotland", year=2024)

    assert text == "## Scotland in 2024\n\nNo standard sale of 2024 is published here."


def test_a_snapshot_without_the_outlines_draws_no_map(space: Path) -> None:
    house = house_prices(root=space, datasets=DATASETS)
    assert house is not None
    unoutlined = replace(house, outlines=None, areas=None)
    asked = Address()

    page = read(
        drawn=house_prices_page(
            house=unoutlined,
            region=region_picker(house=unoutlined, params=asked),
            year=year_picker(house=unoutlined, params=asked),
        )
    )

    assert f"the snapshot holds no {REGIONS} {OUTLINES} to outline them" in page
