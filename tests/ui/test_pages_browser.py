from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from tests.store.sample_export import SALES
from tests.ui.promotion_rows import ALIASED, KEY, REASON
from tests.ui.space import Page, console_of, page_address
from tests.ui.test_browser import DRAWN_MS, opened
from tests.ui.test_promotion import promotion_space
from tests.ui.test_versions import SALES_2025_VERSIONS

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from playwright.sync_api import Page as BrowserPage


@pytest.fixture
def console(tmp_path: Path) -> Generator[tuple[str, BrowserPage]]:
    # The whole console, as fryer ui serves it, over the export of a fourth
    # run in which promotion decided
    served = console_of(folder=tmp_path, root=promotion_space(folder=tmp_path))
    with opened(console=served) as each:
        yield each


@pytest.mark.browser
def test_the_promotion_page_shows_why_an_asset_is_held_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.PROMOTION))

    expect(page.get_by_text(REASON)).to_be_visible(timeout=DRAWN_MS)
    expect(page.get_by_role("cell", name=ALIASED)).to_be_visible(timeout=DRAWN_MS)


@pytest.mark.browser
def test_the_version_page_shows_the_versions_of_the_key_picked_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.VERSION))
    expect(page.get_by_text(f"Versions of {ALIASED} {KEY}")).to_be_visible(
        timeout=DRAWN_MS
    )

    page.get_by_role("combobox").select_option(f"{SALES} 2025")

    for each in SALES_2025_VERSIONS:
        expect(page.get_by_text(each.data_id)).to_be_visible(timeout=DRAWN_MS)


@pytest.mark.browser
def test_a_hash_pasted_into_the_lookup_page_is_explained_in_a_browser(
    console: tuple[str, BrowserPage],
) -> None:
    address, page = console
    page.goto(page_address(served=address, page=Page.LOOKUP))
    rebuilt = SALES_2025_VERSIONS[-1]

    box = page.get_by_role("textbox")
    box.fill(rebuilt.data_id[:12])
    box.press("Enter")

    expect(page.get_by_text(rebuilt.data_id, exact=True)).to_be_visible(
        timeout=DRAWN_MS
    )
    expect(page.get_by_text(f"the data id of {SALES} 2025")).to_be_visible(
        timeout=DRAWN_MS
    )
