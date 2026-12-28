import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Street crime")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.crime_page import (
        StreetCrime,
        region_picker,
        street_crime,
        street_crime_page,
        type_picker,
        year_picker,
    )
    from fryer.ui.root import console_root


@app.cell
def _() -> tuple[StreetCrime | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the aggregates are read once a session, the figures they are
    # checked against and police.uk's words from this checkout's declarations
    street = street_crime(root=console_root(args=mo.cli_args()), datasets=DATASETS)
    return (street,)


@app.cell
def _(
    street: StreetCrime | None,
) -> tuple[mo.ui.dropdown | None, mo.ui.dropdown | None, mo.ui.dropdown | None]:
    # Picked from the page's address, which each pick then changes
    region = region_picker(street=street, params=mo.query_params())
    crime_type = type_picker(street=street, params=mo.query_params())
    year = year_picker(street=street, params=mo.query_params())
    return region, crime_type, year


@app.cell
def _(
    street: StreetCrime | None,
    region: mo.ui.dropdown | None,
    crime_type: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> None:
    street_crime_page(street=street, region=region, crime_type=crime_type, year=year)


if __name__ == "__main__":
    app.run()
