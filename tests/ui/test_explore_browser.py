from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from fryer.ui.areas import REGIONS
from fryer.ui.rows import PAGE_ROWS
from tests.cli.fixture import SALES
from tests.ui.explore_space import PAGES, SALES_ROWS, copies, explore_space
from tests.ui.house_prices_space import SOLD
from tests.ui.space import Page, console_of, page_address
from tests.ui.test_browser import DRAWN_MS, opened

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from playwright.sync_api import Locator
    from playwright.sync_api import Page as BrowserPage

# The sales of the one town the examples name beside Exampleton
TOWN = "SAMPLEFORD"


@pytest.fixture
def console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    # The whole console, as fryer ui serves it, over a night's run of the
    # sales examples, each copied, the directory and the outlines
    served = console_of(folder=tmp_path, root=explore_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


def _kept(*, rows: int) -> str:
    return f"{rows} of the {SALES_ROWS} rows are kept."


def _ids(*, page: BrowserPage) -> Locator:
    # The rows' table alone
    table = page.locator("table", has=page.locator("th", has_text="id_transaction"))
    return table.locator("tbody tr td:first-child")


def _stored_ids() -> list[str]:
    # Every sale's id in the order the store keeps them: by key, then by id
    return [
        line.split(b",")[0].strip(b'"').decode()
        for key in sorted(SOLD)
        for line in sorted(copies(data=SOLD[key].read_bytes()).splitlines())
    ]


@pytest.mark.browser
def test_the_sales_are_filtered_charted_paged_and_brushed_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    opening = f"{page_address(served=address, page=Page.EXPLORE)}&asset={SALES}"
    page.goto(opening)
    expect(page.get_by_text(_kept(rows=SALES_ROWS))).to_be_visible(timeout=DRAWN_MS)
    # The price histogram and the map, each drawn by Vega
    expect(page.locator(".vega-embed")).to_have_count(2, timeout=DRAWN_MS)
    expect(page.get_by_text(f"Page, of {PAGES}")).to_be_visible()

    # The second page of the rows as stored
    number = page.locator("marimo-number input")
    number.fill("2")
    number.press("Enter")
    expect(_ids(page=page).first).to_have_text(
        _stored_ids()[PAGE_ROWS], timeout=DRAWN_MS
    )
    expect(page).to_have_url(f"{opening}&page=2")

    # Filtered by town, kept in the address, and shown from the first page
    town = page.get_by_label("town_city contains")
    town.fill(TOWN.lower())
    town.press("Enter")
    towns = sum(
        line.count(TOWN.encode())
        for path in SOLD.values()
        for line in copies(data=path.read_bytes()).splitlines()
    )
    expect(page.get_by_text(_kept(rows=towns))).to_be_visible(timeout=DRAWN_MS)
    expect(page).to_have_url(f"{opening}&town_city.contains={TOWN.lower()}")

    # A brush across the lowest prices narrows the rows further
    _brush(page=page)
    expect(page.get_by_text(_kept(rows=towns))).to_be_hidden(timeout=DRAWN_MS)
    expect(page.get_by_text(f"of the {SALES_ROWS} rows are kept.")).to_be_visible()

    # Charted by date instead, the chart kept in the address
    page.get_by_role("combobox", name="Chart").select_option("date, over time")
    expect(page).to_have_url(
        f"{opening}&town_city.contains={TOWN.lower()}&chart=date", timeout=DRAWN_MS
    )
    expect(page.get_by_text(_kept(rows=towns))).to_be_visible(timeout=DRAWN_MS)


def _brush(*, page: BrowserPage) -> None:
    # Across the left of the histogram, from its lowest band, as a person
    # drags; Vega draws it on a canvas, so by where its bars are
    chart = page.locator(".vega-embed").first.locator("canvas")
    expect(chart).to_be_visible(timeout=DRAWN_MS)
    box = chart.bounding_box()
    assert box is not None
    y = box["y"] + box["height"] * 0.7
    page.mouse.move(box["x"] + box["width"] * 0.1, y)
    page.mouse.down()
    page.mouse.move(box["x"] + box["width"] * 0.3, y, steps=8)
    page.mouse.up()


@pytest.mark.browser
def test_another_asset_picked_is_explored_afresh_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    explore = page_address(served=address, page=Page.EXPLORE)
    page.goto(f"{explore}&asset={SALES}&town_city.contains=nowhere")
    expect(page.get_by_text(_kept(rows=0))).to_be_visible(timeout=DRAWN_MS)

    page.get_by_role("combobox", name="Asset").select_option(REGIONS)
    expect(page).to_have_url(f"{explore}&asset={REGIONS}", timeout=DRAWN_MS)
    expect(page.get_by_text("are not shown")).to_be_visible(timeout=DRAWN_MS)
