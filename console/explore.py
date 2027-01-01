import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Explore")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.explore import Explorable, explorable_of
    from fryer.ui.explore_page import (
        Brushed,
        Narrowed,
        Opened,
        asset_picker,
        brushed_of,
        chart_of,
        chart_picker,
        explore_page,
        filter_controls,
        map_of,
        narrowed_of,
        opened_of,
        rows_picker,
        sort_of,
    )
    from fryer.ui.relation import SESSION
    from fryer.ui.root import console_root


@app.cell
def _() -> tuple[Explorable | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the snapshot and the declarations of this checkout are read once a
    # session, and every view after is a query of the session's DuckDB
    explorable = explorable_of(
        root=console_root(args=mo.cli_args()), datasets=DATASETS, limits=SESSION
    )
    return (explorable,)


@app.cell
def _(explorable: Explorable | None) -> tuple[mo.ui.dropdown | None]:
    asset = asset_picker(explorable=explorable, params=mo.query_params())
    return (asset,)


@app.cell
def _(
    explorable: Explorable | None, asset: mo.ui.dropdown | None
) -> tuple[
    mo.ui.dropdown | None,
    mo.ui.dictionary | None,
    Opened | None,
    mo.ui.dropdown | None,
]:
    # Each control a name of its own, as marimo runs again what reads an
    # element only where a cell names it; each starts at the address's
    opened = opened_of(explorable=explorable, asset=asset, params=mo.query_params())
    filters = filter_controls(opened=opened, params=mo.query_params())
    chart = chart_picker(opened=opened, params=mo.query_params())
    sort = sort_of(opened=opened, params=mo.query_params())
    return chart, filters, opened, sort


@app.cell
def _(
    opened: Opened | None,
    filters: mo.ui.dictionary | None,
    chart: mo.ui.dropdown | None,
) -> tuple[mo.ui.altair_chart | None, Narrowed | None]:
    narrowed = narrowed_of(opened=opened, filters=filters, chart=chart)
    drawn = chart_of(narrowed=narrowed)
    return drawn, narrowed


@app.cell
def _(
    narrowed: Narrowed | None, drawn: mo.ui.altair_chart | None
) -> tuple[Brushed | None, mo.ui.number | None]:
    brushed = brushed_of(narrowed=narrowed, drawn=drawn)
    page = rows_picker(brushed=brushed, params=mo.query_params())
    return brushed, page


@app.cell
def _(opened: Opened | None, brushed: Brushed | None) -> tuple[mo.Html | None]:
    # Apart from the page of rows, so turning one maps nothing again
    mapped = map_of(opened=opened, brushed=brushed)
    return (mapped,)


@app.cell
def _(  # noqa: PLR0913, PLR0917 - marimo passes a cell what it reads, by position
    explorable: Explorable | None,
    asset: mo.ui.dropdown | None,
    opened: Opened | None,
    filters: mo.ui.dictionary | None,
    chart: mo.ui.dropdown | None,
    narrowed: Narrowed | None,
    drawn: mo.ui.altair_chart | None,
    brushed: Brushed | None,
    mapped: mo.Html | None,
    sort: mo.ui.dropdown | None,
    page: mo.ui.number | None,
) -> None:
    explore_page(
        explorable=explorable,
        asset=asset,
        opened=opened,
        filters=filters,
        chart=chart,
        narrowed=narrowed,
        drawn=drawn,
        brushed=brushed,
        mapped=mapped,
        sort=sort,
        page=page,
    )


if __name__ == "__main__":
    app.run()
