from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from fryer.ui.crime_page import TITLE
from fryer.ui.published import Outcome
from tests.ui.crime_space import YEARS, crime_space
from tests.ui.space import Page, console_of, page_address
from tests.ui.test_browser import DRAWN_MS, opened

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from playwright.sync_api import Page as BrowserPage

# The charts the page draws of the examples, each by Vega in a frame of its
# own: the map of the regions, two over time, the forces, how concentrated
# each type is and the outcomes; too few months are published for the seasons
CHARTS = 6


@pytest.fixture
def console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    # The whole console, as fryer ui serves it, over a night's run of the
    # examples the dashboard reads
    served = console_of(folder=tmp_path, root=crime_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_crime_dashboard_draws_its_charts_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.CRIME))

    expect(page.get_by_role("heading", name=TITLE.removeprefix("# "))).to_be_visible(
        timeout=DRAWN_MS
    )
    expect(
        page.get_by_role(
            "heading", name=f"England and Wales in {max(YEARS)}", exact=True
        )
    ).to_be_visible(timeout=DRAWN_MS)
    # Vega draws each into an SVG or a canvas of its own
    expect(page.locator(".vega-embed")).to_have_count(CHARTS, timeout=DRAWN_MS)
    expect(page.get_by_text(f"All crimes by region in {max(YEARS)}")).to_be_visible(
        timeout=DRAWN_MS
    )
    expect(page.get_by_role("cell", name=Outcome.NOT_PUBLISHED).first).to_be_visible(
        timeout=DRAWN_MS
    )


@pytest.mark.browser
def test_a_region_and_type_picked_are_drawn_and_kept_in_the_address_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.CRIME))
    pickers = page.get_by_role("combobox")
    expect(pickers.first).to_be_visible(timeout=DRAWN_MS)

    # The directory example's English postcodes are in a synthetic region
    pickers.nth(0).select_option("E12999001")
    page.wait_for_url("**region=E12999001**", timeout=DRAWN_MS)
    pickers.nth(1).select_option("Burglary")

    expect(
        page.get_by_role("heading", name=f"E12999001 in {max(YEARS)}", exact=True)
    ).to_be_visible(timeout=DRAWN_MS)
    expect(page.get_by_text("crimes of burglary were recorded")).to_be_visible(
        timeout=DRAWN_MS
    )
    page.wait_for_url("**type=burglary**", timeout=DRAWN_MS)
