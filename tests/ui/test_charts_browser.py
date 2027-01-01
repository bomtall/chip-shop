from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from tests.ui.space import page_address, pages_console
from tests.ui.test_browser import DRAWN_MS, opened

if TYPE_CHECKING:
    from pathlib import Path

# The tallest share each chart draws, so its ticks are 5, 0.5, 0.2 and 0.05
# points apart, steps that one fixed precision would write alike
TOPS = (0.3, 0.03, 0.012, 0.002)
SHARES = "shares.py"
# A page of a share axis at each height, as fryer.ui.charts draws one, in SVG,
# whose labels a test can read, where marimo would draw a canvas
PAGE = """
import marimo

app = marimo.App()

with app.setup:
    import marimo as mo
    import polars as pl

    from fryer.ui.charts import PRICE_BANDS, Measure, Titled, Unit, band_bars


@app.cell
def _():
    def drawn(top):
        frame = pl.DataFrame(
            {
                "band_bottom": [0, 5_000, 10_000],
                "band_top": [5_000, 10_000, 15_000],
                "band": ["First", "Second", "Third"],
                "sales": [1, 2, 3],
                "share": [top / 3, top / 2, top],
            }
        )
        chart = band_bars(
            frame=frame,
            banded=PRICE_BANDS,
            measure=Measure(column="share", title="Share", unit=Unit.SHARE),
            counted=Measure(column="sales", title="Sales", unit=Unit.COUNT),
            titled=Titled(title=f"Up to {top}", subtitle="Synthetic"),
        )
        return chart.properties(usermeta={"embedOptions": {"renderer": "svg"}})

    mo.vstack([drawn(top) for top in TOPS])
    return
"""
Y_LABELS = "g.role-axis[aria-label^='Y-axis'] .role-axis-label text"


@pytest.mark.browser
def test_a_share_axis_writes_no_two_ticks_alike_in_a_browser(tmp_path: Path) -> None:
    pages = tmp_path / "pages"
    pages.mkdir()
    (pages / SHARES).write_text(PAGE.replace("TOPS", repr(TOPS)), encoding="utf-8")
    console = pages_console(folder=tmp_path, pages=pages, root=tmp_path)
    with opened(console=console) as (address, page):
        page.goto(page_address(served=address, page=SHARES))
        charts = page.locator(".vega-embed")
        expect(charts).to_have_count(len(TOPS), timeout=DRAWN_MS)
        for each in range(len(TOPS)):
            labels = charts.nth(each).locator(Y_LABELS)
            expect(labels.first).to_be_attached(timeout=DRAWN_MS)
            written = labels.all_text_contents()
            # From zero, as a share's axis starts, and each tick told apart
            assert written[0] == "0%"
            assert 1 < len(set(written)) == len(written)
