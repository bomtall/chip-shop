import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Development and health around the world")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.root import console_root
    from fryer.ui.world_page import (
        World,
        place_picker,
        world,
        world_page,
        year_picker,
    )


@app.cell
def _() -> tuple[World | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the panels are read once a session, the figures they are checked
    # against from this checkout's declarations
    panels = world(root=console_root(args=mo.cli_args()), datasets=DATASETS)
    return (panels,)


@app.cell
def _(
    panels: World | None,
) -> tuple[mo.ui.dropdown | None, mo.ui.dropdown | None]:
    # Picked from the page's address, which each pick then changes
    place = place_picker(world=panels, params=mo.query_params())
    year = year_picker(world=panels, params=mo.query_params())
    return place, year


@app.cell
def _(
    panels: World | None,
    place: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> None:
    world_page(world=panels, place=place, year=year)


if __name__ == "__main__":
    app.run()
