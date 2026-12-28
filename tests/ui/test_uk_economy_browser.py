from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from fryer.ui.published import Outcome
from fryer.ui.uk_economy_page import TITLE
from tests.ui.space import Page, console_of, page_address
from tests.ui.test_browser import DRAWN_MS, opened
from tests.ui.uk_economy_space import uk_economy_space

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from playwright.sync_api import Page as BrowserPage

# The charts the page draws, each by Vega in a frame of its own: three of
# prices, the Beveridge curve, two of pay, two of shops and factories, and
# the balance sheet
CHARTS = 9


@pytest.fixture
def console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    # The whole console, as fryer ui serves it, over a night's run of the
    # examples the dashboard reads
    served = console_of(folder=tmp_path, root=uk_economy_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_uk_economy_dashboard_draws_its_charts_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.UK_ECONOMY))

    expect(page.get_by_role("heading", name=TITLE.removeprefix("# "))).to_be_visible(
        timeout=DRAWN_MS
    )
    expect(page.get_by_text("In the 12 months to November 2026")).to_be_visible(
        timeout=DRAWN_MS
    )
    # Vega draws each into an SVG or a canvas of its own
    expect(page.locator(".vega-embed")).to_have_count(CHARTS, timeout=DRAWN_MS)
    expect(
        page.get_by_role("cell", name=Outcome.WITHIN, exact=True).first
    ).to_be_visible(timeout=DRAWN_MS)


@pytest.mark.browser
def test_a_month_picked_is_drawn_and_kept_in_the_address_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.UK_ECONOMY))
    month = page.get_by_role("combobox").first
    expect(month).to_be_visible(timeout=DRAWN_MS)

    month.select_option("October 2022")

    expect(page.get_by_text("In the 12 months to October 2022")).to_be_visible(
        timeout=DRAWN_MS
    )
    page.wait_for_url("**month=2022-10**", timeout=DRAWN_MS)
