from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect, sync_playwright

from fryer.ui.graph_page import label
from tests.ui.space import sample_console, serving
from tests.ui.test_data_graph import GRAPH

if TYPE_CHECKING:
    from pathlib import Path

# The page draws once marimo has run it and Mermaid has laid it out
DRAWN_MS = 30_000


@pytest.mark.browser
def test_the_graph_page_draws_every_asset_by_name_and_hash_in_a_browser(
    tmp_path: Path,
) -> None:
    # The page as a person sees it: served by marimo, run in its kernel and
    # drawn by Chromium, headless
    with (
        serving(console=sample_console(folder=tmp_path)) as address,
        sync_playwright() as playwright,
    ):
        browser = playwright.chromium.launch()
        try:
            page = browser.new_page()
            page.goto(address)
            for node in GRAPH.nodes:
                expect(page.get_by_text(label(node=node))).to_be_visible(
                    timeout=DRAWN_MS
                )
                expect(page.get_by_text(node.content_hash)).to_be_visible(
                    timeout=DRAWN_MS
                )
        finally:
            browser.close()
