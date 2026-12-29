import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Road collisions")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.collisions_page import (
        Collisions,
        collisions,
        collisions_page,
        region_picker,
        year_picker,
    )
    from fryer.ui.root import console_root


@app.cell
def _() -> tuple[Collisions | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the aggregates are read once a session, the figures they are
    # checked against from this checkout's declarations
    roads = collisions(root=console_root(args=mo.cli_args()), datasets=DATASETS)
    return (roads,)


@app.cell
def _(
    roads: Collisions | None,
) -> tuple[mo.ui.dropdown | None, mo.ui.dropdown | None]:
    # Picked from the page's address, which each pick then changes
    region = region_picker(collisions=roads, params=mo.query_params())
    year = year_picker(collisions=roads, params=mo.query_params())
    return region, year


@app.cell
def _(
    roads: Collisions | None,
    region: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> None:
    collisions_page(collisions=roads, region=region, year=year)


if __name__ == "__main__":
    app.run()
