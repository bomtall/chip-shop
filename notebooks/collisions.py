import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Road collisions")

with app.setup:
    import marimo as mo

    # Kept here, though only the cells' types name it, as marimo runs the
    # imports of an app's setup alone
    import polars as pl  # noqa: TC002

    from fryer.analysis.collisions import (
        COLLISIONS,
        by_district,
        unlocated_by_year,
        unlocated_chart,
    )
    from fryer.analysis.pin import pin_note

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
def _(at: RunId | None) -> tuple[pl.LazyFrame]:
    # Read from the spaces the settings name, never a path
    collisions = read(asset=COLLISIONS, at=at)
    mo.md(pin_note(at=at))
    return (collisions,)


@app.cell
def _(collisions: pl.LazyFrame) -> tuple[pl.DataFrame]:
    unlocated = unlocated_by_year(collisions=collisions)
    mo.vstack([unlocated_chart(unlocated=unlocated), unlocated])
    return (unlocated,)


@app.cell
def _(collisions: pl.LazyFrame) -> tuple[pl.DataFrame]:
    districts = by_district(collisions=collisions)
    mo.vstack([mo.md("## Collisions by ONS district"), districts])
    return (districts,)


if __name__ == "__main__":
    app.run()
