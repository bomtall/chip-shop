from contextlib import contextmanager
from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect, sync_playwright

from fryer.cli.tables import SHORT_HASH
from fryer.store.exported import exported
from fryer.ui.graph_page import label
from fryer.ui.sources import sources
from fryer.ui.sources_page import probe_line
from tests.store.sample_export import FIRST, SECOND
from tests.ui.held import held_space
from tests.ui.space import Page, console_of, page_address, sample_console, serving
from tests.ui.test_data_graph import GRAPH
from tests.ui.test_validation import VIEW

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from playwright.sync_api import Page as BrowserPage

    from fryer.cli.console import Console

# The page draws once marimo has run it and Mermaid has laid it out
DRAWN_MS = 30_000


@contextmanager
def opened(*, console: Console) -> Generator[tuple[str, BrowserPage]]:
    # The console served as fryer ui serves it, every page in its folder, open
    # in Chromium, headless, and stopped however the test ends
    with serving(console=console) as address, sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            yield address, browser.new_page()
        finally:
            browser.close()


@pytest.mark.browser
def test_the_home_page_links_every_page_in_a_browser(tmp_path: Path) -> None:
    with opened(console=sample_console(folder=tmp_path)) as (address, page):
        page.goto(address)
        for each in Page:
            expect(
                page.locator(f'a[href="{page_address(served=address, page=each)}"]')
            ).to_be_visible(timeout=DRAWN_MS)


@pytest.mark.browser
def test_the_graph_page_draws_every_asset_by_name_and_hash_in_a_browser(
    tmp_path: Path,
) -> None:
    # The page as a person sees it: served by marimo, run in its kernel and
    # drawn by Chromium
    with opened(console=sample_console(folder=tmp_path)) as (address, page):
        page.goto(page_address(served=address, page=Page.GRAPH))
        for node in GRAPH.nodes:
            expect(page.get_by_text(label(node=node))).to_be_visible(timeout=DRAWN_MS)
            expect(page.get_by_text(node.content_hash)).to_be_visible(timeout=DRAWN_MS)


@pytest.mark.browser
def test_the_validation_page_shows_a_held_key_and_its_waiver_entry_in_a_browser(
    tmp_path: Path,
) -> None:
    console = console_of(folder=tmp_path, root=held_space(folder=tmp_path))
    with opened(console=console) as (address, page):
        page.goto(page_address(served=address, page=Page.VALIDATION))
        expect(page.get_by_role("cell", name="holds it")).to_be_visible(
            timeout=DRAWN_MS
        )
        expect(page.get_by_role("cell", name="waived")).to_be_visible(timeout=DRAWN_MS)
        expect(page.get_by_text(VIEW.failing[0].release.says)).to_be_visible(
            timeout=DRAWN_MS
        )
        for line in VIEW.failing[0].release.entry:
            expect(page.locator("pre")).to_contain_text(line, timeout=DRAWN_MS)


@pytest.mark.browser
def test_the_plan_page_draws_the_next_plan_in_a_browser(tmp_path: Path) -> None:
    # Planned from this checkout's declarations against the sample export
    with opened(console=sample_console(folder=tmp_path)) as (address, page):
        page.goto(page_address(served=address, page=Page.PLAN))
        expect(page.get_by_text("What the next scheduled run would do")).to_be_visible(
            timeout=DRAWN_MS
        )
        expect(
            page.get_by_role("cell", name="raw.land_registry.price_paid").first
        ).to_be_visible(timeout=DRAWN_MS)


@pytest.mark.browser
def test_the_runs_page_draws_the_last_runs_in_a_browser(tmp_path: Path) -> None:
    with opened(console=sample_console(folder=tmp_path)) as (address, page):
        page.goto(page_address(served=address, page=Page.RUNS))
        for run in (FIRST, SECOND):
            expect(page.get_by_role("cell", name=run, exact=True)).to_be_visible(
                timeout=DRAWN_MS
            )


@pytest.mark.browser
def test_the_sources_page_shows_every_source_with_its_last_probe_and_change(
    tmp_path: Path,
) -> None:
    console = sample_console(folder=tmp_path)
    with opened(console=console) as (address, page):
        page.goto(page_address(served=address, page=Page.SOURCES))
        for source in sources(exported=exported(root=console.root)):
            expect(page.get_by_role("heading", name=source.asset)).to_be_visible(
                timeout=DRAWN_MS
            )
            assert source.probe is not None
            expect(page.get_by_text(probe_line(probe=source.probe))).to_be_visible(
                timeout=DRAWN_MS
            )
            for key in source.keys:
                assert key.changed is not None
                expect(
                    page.get_by_text(key.changed.content_hash[:SHORT_HASH]).first
                ).to_be_visible(timeout=DRAWN_MS)
