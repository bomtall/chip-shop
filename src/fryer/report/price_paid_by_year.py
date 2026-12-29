import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Price paid by year")

with app.setup:
    import marimo as mo

    # Kept here, though only the cells' types name them until at is pinned to
    # a run, as marimo runs the imports of an app's setup alone
    import polars as pl  # noqa: TC002

    from fryer.analysis.pin import pin_note
    from fryer.analysis.price_paid import SALES, sales_by_year
    from fryer.core.ids import RunId  # noqa: TC001
    from fryer.read import read


@app.cell
def _() -> tuple[RunId | None]:
    # The run whose snapshot the notebook reads. Built as report.price_paid_by_year,
    # it is given what each key reads instead, and the ledger says which run
    # published that; pinned to that run, the notebook reads the same rows
    at = None
    return (at,)


@app.cell
def _(at: RunId | None) -> tuple[pl.LazyFrame]:
    # Shown by a call, not as the cell's last expression, which marimo runs
    # apart from the file, so coverage would not see it
    mo.output.replace(mo.md(pin_note(at=at)))
    # Read from the spaces the settings name, never a path
    sales = read(asset=SALES, at=at)
    return (sales,)


@app.cell
def _(sales: pl.LazyFrame) -> tuple[pl.DataFrame]:
    # Shown within the spinner, not by the cell's last expression, as above
    with mo.status.spinner(title="Counting the sales of each year"):
        by_year = sales_by_year(sales=sales)
        mo.output.replace(mo.vstack([mo.md("## Sales each year"), by_year]))
    return (by_year,)
