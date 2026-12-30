import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Price paid")

with app.setup:
    import marimo as mo

    # Kept here, though only the cells' types name it, as marimo runs the
    # imports of an app's setup alone
    import polars as pl  # noqa: TC002

    from fryer.analysis.pin import pin_note
    from fryer.analysis.price_paid import (
        GROUPING_TITLES,
        POSTCODES,
        SALES,
        Grouping,
        grouping_chart,
        price_quantiles,
        quantiles_chart,
        sales_by_grouping,
        sales_by_year,
        unlisted_by_year,
        unlisted_postcodes,
    )

    # As polars is, until at is pinned to a run
    from fryer.core.ids import RunId  # noqa: TC001
    from fryer.read import read


@app.cell
def _() -> tuple[RunId | None]:
    # The run whose snapshot every cell reads, so the notebook reads the same
    # rows however later runs change them; None reads what readers see now
    at = None
    return (at,)


@app.cell
def _(at: RunId | None) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    # Read from the spaces the settings name, never a path
    sales = read(asset=SALES, at=at)
    postcodes = read(asset=POSTCODES, at=at)
    mo.md(pin_note(at=at))
    return sales, postcodes


@app.cell
def _(sales: pl.LazyFrame) -> tuple[pl.DataFrame]:
    by_year = sales_by_year(sales=sales)
    mo.vstack([mo.md("## Sales each year"), by_year])
    return (by_year,)


@app.cell
def _() -> tuple[mo.ui.dropdown]:
    grouping = mo.ui.dropdown(
        options={title: each for each, title in GROUPING_TITLES.items()},
        value=GROUPING_TITLES[Grouping.PROPERTY_TYPE],
        label="Counted by",
    )
    return (grouping,)


@app.cell
def _(sales: pl.LazyFrame, grouping: mo.ui.dropdown) -> tuple[pl.DataFrame]:
    by_grouping = sales_by_grouping(sales=sales, grouping=grouping.value)
    mo.vstack([grouping, grouping_chart(counted=by_grouping, grouping=grouping.value)])
    return (by_grouping,)


@app.cell
def _(sales: pl.LazyFrame) -> tuple[pl.DataFrame]:
    quantiles = price_quantiles(sales=sales)
    quantiles_chart(quantiles=quantiles)
    return (quantiles,)


@app.cell
def _(
    sales: pl.LazyFrame, postcodes: pl.LazyFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    unlisted = unlisted_by_year(sales=sales, postcodes=postcodes)
    unlisted_codes = unlisted_postcodes(sales=sales, postcodes=postcodes)
    mo.vstack(
        [
            mo.md("## Sales whose postcode the directory does not list"),
            unlisted,
            unlisted_codes,
        ]
    )
    return unlisted, unlisted_codes


if __name__ == "__main__":
    app.run()
