from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from tests.store.sample_export import FIRST, SALES, SALES_2024, SECOND
from tests.ui.asset_space import asset_space
from tests.ui.space import Page, console_of, page_address
from tests.ui.test_browser import DRAWN_MS, opened

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.browser
def test_the_asset_page_shows_the_asset_picked_in_a_browser(tmp_path: Path) -> None:
    console = console_of(folder=tmp_path, root=asset_space(folder=tmp_path))
    with opened(console=console) as (address, page):
        page.goto(page_address(served=address, page=Page.ASSET))
        expect(page.get_by_role("combobox")).to_be_visible(timeout=DRAWN_MS)

        page.get_by_role("combobox").select_option(SALES)

        expect(page.get_by_role("heading", name=f"Asset {SALES}")).to_be_visible(
            timeout=DRAWN_MS
        )
        # Planned from this checkout, which declares the year readers see
        expect(page.get_by_role("cell", name=SALES_2024)).to_be_visible(
            timeout=DRAWN_MS
        )
        for run in (FIRST, SECOND):
            expect(page.get_by_role("cell", name=run, exact=True).first).to_be_visible(
                timeout=DRAWN_MS
            )
        expect(
            page.get_by_role("columnheader", name="Nulls in postcode")
        ).to_be_visible(timeout=DRAWN_MS)
