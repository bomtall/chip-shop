from typing import TYPE_CHECKING

import pytest
from playwright.sync_api import expect

from tests.ui.large_space import FIRST, PLACES, SECOND, stored
from tests.ui.space import page_address, pages_console
from tests.ui.test_browser import DRAWN_MS, opened

if TYPE_CHECKING:
    from pathlib import Path

    from playwright.sync_api import Locator
    from playwright.sync_api import Page as BrowserPage

LARGE = "large.py"
# A page of the large-data components over synthetic sales, as a page built
# from them reads an asset: each page of rows, its sort and the brush across
# its prices queries DuckDB, and the histogram is drawn in SVG, which a test
# can brush and read, where marimo would draw a canvas
PAGE = """
import marimo

app = marimo.App()

with app.setup:
    import marimo as mo

    from fryer.ui.binned import ROWS, Bands, brushed_bands, histogram
    from fryer.ui.charts import (
        BRUSH,
        PRICE_BANDS,
        Measure,
        Titled,
        Unit,
        band_bars,
        brushable,
    )
    from fryer.ui.conditions import filtered
    from fryer.ui.relation import SESSION, columns_of, connected, counted, relation_of
    from fryer.ui.root import console_root
    from fryer.ui.rows import (
        order_of,
        page_picker,
        pages_in,
        rows_page,
        rows_table,
        sort_picker,
    )
    from fryer.ui.written import pounds

    SIZE = 2


@app.cell
def _():
    relation = relation_of(
        connection=connected(limits=SESSION),
        root=console_root(args=mo.cli_args()),
        contents=CONTENTS,
    )
    bands = Bands(bottom=0, top=400_000, width=100_000, written=pounds)
    return bands, relation


@app.cell
def _(bands, relation):
    sales = Measure(column=ROWS, title="Sales", unit=Unit.COUNT)
    chart = band_bars(
        frame=histogram(relation=relation, column="price", bands=bands),
        banded=PRICE_BANDS,
        measure=sales,
        counted=sales,
        titled=Titled(title="Prices", subtitle="Synthetic"),
    )
    drawn = {"embedOptions": {"renderer": "svg"}}
    prices = mo.ui.altair_chart(brushable(chart=chart).properties(usermeta=drawn))
    sort = sort_picker(
        params=mo.query_params(), columns=columns_of(relation=relation)
    )
    return prices, sort


@app.cell
def _(bands, prices, relation):
    narrowed = filtered(
        relation=relation,
        conditions=brushed_bands(
            selected=prices.selections.get(BRUSH, {}), column="price", bands=bands
        ),
    )
    page = page_picker(
        params=mo.query_params(),
        pages=pages_in(rows=counted(relation=narrowed), size=SIZE),
    )
    return narrowed, page


@app.cell
def _(narrowed, page, prices, relation, sort):
    shown = rows_page(
        relation=narrowed,
        order=order_of(sort=sort.value, columns=columns_of(relation=relation)),
        number=int(page.value),
        size=SIZE,
    )
    total = mo.md(f"{shown.rows} sales")
    mo.vstack([prices, sort, page, total, mo.Html(rows_table(page=shown))])
    return
"""


def _ids(*, page: BrowserPage) -> Locator:
    # The rows' table alone, not the chart's tooltip
    rows = page.locator("table", has=page.locator("th", has_text="postcode"))
    return rows.locator("tbody tr td:first-child")


@pytest.mark.browser
def test_a_large_table_pages_sorts_and_follows_a_brush_in_a_browser(
    tmp_path: Path,
) -> None:
    root = tmp_path / "space"
    contents = stored(root=root, frames=[FIRST, SECOND], key="id", digits={})
    pages = tmp_path / "pages"
    pages.mkdir()
    (pages / LARGE).write_text(
        PAGE.replace("CONTENTS", repr(contents)), encoding="utf-8"
    )
    console = pages_console(folder=tmp_path, pages=pages, root=root)
    with opened(console=console) as (address, page):
        page.goto(page_address(served=address, page=LARGE))
        expect(page.get_by_text("7 sales")).to_be_visible(timeout=DRAWN_MS)
        expect(_ids(page=page)).to_have_text(["a1", "a2"])

        # Sorted, and the sort kept in the address, so the view can be sent
        page.get_by_role("combobox").select_option("price, highest first")
        expect(_ids(page=page)).to_have_text(["a4", "b1"], timeout=DRAWN_MS)
        expect(page).to_have_url(f"{address}?file={LARGE}&sort=-price")

        # The next page of the sorted rows
        number = page.locator("marimo-number input")
        number.fill("2")
        number.press("Enter")
        expect(_ids(page=page)).to_have_text(["a2", "a3"], timeout=DRAWN_MS)
        expect(page).to_have_url(f"{address}?file={LARGE}&sort=-price&page=2")

        # A brush across the two lowest bands leaves the sales up to £200,000,
        # on the first page again, as there is only one
        _brush(page=page, first=0, last=1)
        expect(page.get_by_text("2 sales")).to_be_visible(timeout=DRAWN_MS)
        expect(_ids(page=page)).to_have_text(["a1", "b3"])


def _brush(*, page: BrowserPage, first: int, last: int) -> None:
    # Across the page's first chart, from inside one bar to inside another,
    # at the height of the first, as a person drags
    bars = page.locator(".vega-embed").first.locator(
        "svg path[aria-roledescription='bar']"
    )
    expect(bars.first).to_be_attached(timeout=DRAWN_MS)
    start = bars.nth(first).bounding_box()
    end = bars.nth(last).bounding_box()
    assert start is not None
    assert end is not None
    y = start["y"] + start["height"] / 2
    page.mouse.move(start["x"] + 1, y)
    page.mouse.down()
    page.mouse.move(end["x"] + end["width"] - 1, y, steps=8)
    page.mouse.up()


OVER_TIME = "over_time.py"
# The rows over time, brushable, and mapped, each in SVG
TIME_PAGE = """
import marimo

app = marimo.App()

with app.setup:
    import marimo as mo

    from fryer.ui.binned import PERIODS, ROWS, Span, brushed_periods, over_time
    from fryer.ui.charts import (
        BRUSH,
        Measure,
        Titled,
        Unit,
        brushable,
        cell_map,
        period_bars,
    )
    from fryer.ui.conditions import filtered
    from fryer.ui.gridded import Places, gridded
    from fryer.ui.relation import SESSION, connected, counted, relation_of
    from fryer.ui.root import console_root

    DRAWN = {"embedOptions": {"renderer": "svg"}}
    SALES = Measure(column=ROWS, title="Sales", unit=Unit.COUNT)


@app.cell
def _():
    connection = connected(limits=SESSION)
    root = console_root(args=mo.cli_args())
    relation = relation_of(connection=connection, root=root, contents=SOLD)
    places = Places(
        relation=relation_of(connection=connection, root=root, contents=PLACED),
        key="postcode",
        latitude="latitude",
        longitude="longitude",
    )
    return places, relation


@app.cell
def _(places, relation):
    chart = period_bars(
        frame=over_time(relation=relation, column="date", span=Span.MONTH),
        period=PERIODS[Span.MONTH],
        measure=SALES,
        titled=Titled(title="Sales each month", subtitle="Synthetic"),
    )
    months = mo.ui.altair_chart(brushable(chart=chart).properties(usermeta=DRAWN))
    mapped = gridded(relation=relation, on="postcode", places=places, degrees=0.1)
    drawn = cell_map(
        frame=mapped.frame,
        measure=SALES,
        titled=Titled(title="Where", subtitle="Synthetic"),
    ).properties(usermeta=DRAWN)
    return drawn, months


@app.cell
def _(drawn, months, relation):
    narrowed = filtered(
        relation=relation,
        conditions=brushed_periods(
            selected=months.selections.get(BRUSH, {}), column="date", span=Span.MONTH
        ),
    )
    mo.vstack([months, mo.md(f"{counted(relation=narrowed)} sales"), drawn])
    return
"""


@pytest.mark.browser
def test_a_brush_over_time_narrows_the_rows_and_a_map_draws_its_cells_in_a_browser(
    tmp_path: Path,
) -> None:
    root = tmp_path / "space"
    sold = stored(root=root, frames=[FIRST, SECOND], key="id", digits={})
    placed = stored(
        root=root,
        frames=[PLACES],
        key="postcode",
        digits={"latitude": 8, "longitude": 8},
    )
    pages = tmp_path / "pages"
    pages.mkdir()
    (pages / OVER_TIME).write_text(
        TIME_PAGE.replace("SOLD", repr(sold)).replace("PLACED", repr(placed)),
        encoding="utf-8",
    )
    console = pages_console(folder=tmp_path, pages=pages, root=root)
    with opened(console=console) as (address, page):
        page.goto(page_address(served=address, page=OVER_TIME))
        expect(page.get_by_text("7 sales")).to_be_visible(timeout=DRAWN_MS)
        # A cell for each of the two places the lookup holds
        cells = page.locator(".vega-embed svg path[aria-roledescription='square']")
        expect(cells).to_have_count(2, timeout=DRAWN_MS)

        # From January 2020 to March 2020, holding three sales; the sale of
        # no date is in no month
        _brush(page=page, first=0, last=1)
        expect(page.get_by_text("3 sales")).to_be_visible(timeout=DRAWN_MS)
