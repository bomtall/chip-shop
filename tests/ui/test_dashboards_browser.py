from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from fryer.ui import collisions_page, money_page, schools_page, world_page
from fryer.ui.house_prices_page import TITLE
from fryer.ui.published import Outcome
from tests.ui.collisions_space import HAPPENED, collisions_space
from tests.ui.house_prices_space import SOLD, house_prices_space
from tests.ui.international_space import money_space, world_space
from tests.ui.schools_space import schools_space
from tests.ui.space import Page, console_of, page_address
from tests.ui.test_browser import DRAWN_MS, opened

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from playwright.sync_api import Page as BrowserPage

# The charts the page draws, each by Vega in a frame of its own: the map of
# the regions, three over time and one of the year's prices
CHARTS = 5
# The collisions page's: the map, two over time and three of circumstances
COLLISION_CHARTS = 6
# The schools page's: the school's percentile each year, and the map of the
# regions
SCHOOL_CHARTS = 2
# The world's, from its examples: the curve, the spread of incomes, child
# mortality over time and ranked, and the years in ill health, as no example
# country has GDP fifteen years apart
WORLD_CHARTS = 5
# Money's: real rates, one economy's rate and inflation, real rates ranked,
# property's small multiples, credit gaps ranked, and Europe's two
MONEY_CHARTS = 7


@pytest.fixture
def console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    # The whole console, as fryer ui serves it, its dashboards' folder too,
    # over a night's run of the examples the dashboard reads
    served = console_of(folder=tmp_path, root=house_prices_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_house_prices_dashboard_draws_its_charts_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.HOUSE_PRICES))

    expect(page.get_by_role("heading", name=TITLE.removeprefix("# "))).to_be_visible(
        timeout=DRAWN_MS
    )
    expect(
        page.get_by_role("heading", name=f"England and Wales in {max(SOLD)}")
    ).to_be_visible(timeout=DRAWN_MS)
    # Vega draws each into an SVG or a canvas of its own
    expect(page.locator(".vega-embed")).to_have_count(CHARTS, timeout=DRAWN_MS)
    expect(page.get_by_text(f"Median price by region in {max(SOLD)}")).to_be_visible(
        timeout=DRAWN_MS
    )
    expect(page.get_by_role("cell", name=Outcome.NOT_PUBLISHED).first).to_be_visible(
        timeout=DRAWN_MS
    )


@pytest.mark.browser
def test_a_region_picked_is_drawn_and_kept_in_the_address_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.HOUSE_PRICES))
    region = page.get_by_role("combobox").first
    expect(region).to_be_visible(timeout=DRAWN_MS)

    region.select_option("Wales")

    expect(
        page.get_by_role("heading", name=f"Wales in {max(SOLD)}", exact=True)
    ).to_be_visible(timeout=DRAWN_MS)
    page.wait_for_url("**region=W92000004**", timeout=DRAWN_MS)


@pytest.fixture
def roads(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    served = console_of(folder=tmp_path, root=collisions_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_collisions_dashboard_draws_its_charts_in_a_browser(
    roads: tuple[str, BrowserPage],
) -> None:
    address, page = roads
    page.goto(page_address(served=address, page=Page.COLLISIONS))

    expect(
        page.get_by_role("heading", name=collisions_page.TITLE.removeprefix("# "))
    ).to_be_visible(timeout=DRAWN_MS)
    expect(
        page.get_by_role("heading", name=f"Great Britain in {max(HAPPENED)}")
    ).to_be_visible(timeout=DRAWN_MS)
    expect(page.locator(".vega-embed")).to_have_count(
        COLLISION_CHARTS, timeout=DRAWN_MS
    )
    expect(
        page.get_by_text(f"Fatal or serious share by region in {max(HAPPENED)}")
    ).to_be_visible(timeout=DRAWN_MS)
    expect(page.get_by_role("cell", name=Outcome.NOT_PUBLISHED).first).to_be_visible(
        timeout=DRAWN_MS
    )


@pytest.mark.browser
def test_a_collisions_region_picked_is_drawn_and_kept_in_the_address_in_a_browser(
    roads: tuple[str, BrowserPage],
) -> None:
    address, page = roads
    page.goto(page_address(served=address, page=Page.COLLISIONS))
    region = page.get_by_role("combobox").first
    expect(region).to_be_visible(timeout=DRAWN_MS)

    region.select_option("Scotland")

    expect(
        page.get_by_role("heading", name=f"Scotland in {max(HAPPENED)}", exact=True)
    ).to_be_visible(timeout=DRAWN_MS)
    page.wait_for_url("**region=S92000003**", timeout=DRAWN_MS)


@pytest.fixture
def schools_console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    served = console_of(folder=tmp_path, root=schools_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_schools_dashboard_draws_its_charts_in_a_browser(
    schools_console: tuple[str, BrowserPage],
) -> None:
    address, page = schools_console
    page.goto(page_address(served=address, page=Page.SCHOOLS))

    expect(
        page.get_by_role("heading", name=schools_page.TITLE.removeprefix("# "))
    ).to_be_visible(timeout=DRAWN_MS)
    expect(
        page.get_by_role("heading", name="Example School 101 in 2025/26")
    ).to_be_visible(timeout=DRAWN_MS)
    expect(page.locator(".vega-embed")).to_have_count(SCHOOL_CHARTS, timeout=DRAWN_MS)
    expect(page.get_by_role("cell", name=Outcome.WITHIN).first).to_be_visible(
        timeout=DRAWN_MS
    )


@pytest.mark.browser
def test_a_school_picked_is_drawn_and_kept_in_the_address_in_a_browser(
    schools_console: tuple[str, BrowserPage],
) -> None:
    address, page = schools_console
    page.goto(page_address(served=address, page=Page.SCHOOLS))
    # The measure, the year, the council, then the school
    school = page.get_by_role("combobox").nth(3)
    expect(school).to_be_visible(timeout=DRAWN_MS)

    school.select_option("Example School 103")

    expect(
        page.get_by_role("heading", name="Example School 103 in 2025/26")
    ).to_be_visible(timeout=DRAWN_MS)
    page.wait_for_url("**school=999103**", timeout=DRAWN_MS)


@pytest.fixture
def world_console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    served = console_of(folder=tmp_path, root=world_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_world_dashboard_draws_its_charts_and_keeps_a_pick_in_the_address(
    world_console: tuple[str, BrowserPage],
) -> None:
    address, page = world_console
    page.goto(page_address(served=address, page=Page.WORLD))

    expect(
        page.get_by_role("heading", name=world_page.TITLE.removeprefix("# "))
    ).to_be_visible(timeout=DRAWN_MS)
    expect(page.locator(".vega-embed")).to_have_count(WORLD_CHARTS, timeout=DRAWN_MS)
    expect(page.get_by_role("cell", name=Outcome.WITHIN).first).to_be_visible(
        timeout=DRAWN_MS
    )

    page.get_by_role("combobox").first.select_option("Synthetic Economy A")

    expect(
        page.get_by_role("heading", name="Synthetic Economy A in 2024", exact=True)
    ).to_be_visible(timeout=DRAWN_MS)
    page.wait_for_url("**place=QMA**", timeout=DRAWN_MS)


@pytest.fixture
def money_console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    served = console_of(folder=tmp_path, root=money_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_money_dashboard_draws_its_charts_and_keeps_a_pick_in_the_address(
    money_console: tuple[str, BrowserPage],
) -> None:
    address, page = money_console
    page.goto(page_address(served=address, page=Page.MONEY))

    expect(
        page.get_by_role("heading", name=money_page.TITLE.removeprefix("# "))
    ).to_be_visible(timeout=DRAWN_MS)
    expect(page.locator(".vega-embed")).to_have_count(MONEY_CHARTS, timeout=DRAWN_MS)

    page.get_by_role("combobox").nth(1).select_option("Germany")

    expect(
        page.get_by_text("Inflation and unemployment in Germany").first
    ).to_be_visible(timeout=DRAWN_MS)
    page.wait_for_url("**member=DE**", timeout=DRAWN_MS)
