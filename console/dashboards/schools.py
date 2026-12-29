import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Secondary schools")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.root import console_root
    from fryer.ui.schools_page import (
        Schools,
        council_picker,
        measure_picker,
        school_picker,
        schools_page,
        schools_view,
        year_picker,
    )


@app.cell
def _() -> tuple[Schools | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the aggregates are read once a session, the figures they are
    # checked against from this checkout's declarations
    view = schools_view(root=console_root(args=mo.cli_args()), datasets=DATASETS)
    return (view,)


@app.cell
def _(
    view: Schools | None,
) -> tuple[mo.ui.dropdown | None, mo.ui.dropdown | None, mo.ui.dropdown | None]:
    # Picked from the page's address, which each pick then changes
    measure = measure_picker(view=view, params=mo.query_params())
    year = year_picker(view=view, params=mo.query_params())
    council = council_picker(view=view, params=mo.query_params())
    return measure, year, council


@app.cell
def _(
    view: Schools | None, council: mo.ui.dropdown | None
) -> tuple[mo.ui.dropdown | None]:
    # Its own cell, as the schools offered are the council's picked
    school = school_picker(view=view, council=council, params=mo.query_params())
    return (school,)


@app.cell
def _(
    view: Schools | None,
    measure: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
    council: mo.ui.dropdown | None,
    school: mo.ui.dropdown | None,
) -> None:
    schools_page(view=view, measure=measure, year=year, council=council, school=school)


if __name__ == "__main__":
    app.run()
