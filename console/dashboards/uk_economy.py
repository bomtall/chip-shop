import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="The UK economy")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.root import console_root
    from fryer.ui.uk_economy_page import (
        UkEconomy,
        month_picker,
        since_picker,
        uk_economy,
        uk_economy_page,
    )


@app.cell
def _() -> tuple[UkEconomy | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the aggregates are read once a session, the figures they are
    # checked against from this checkout's declarations
    economy = uk_economy(root=console_root(args=mo.cli_args()), datasets=DATASETS)
    return (economy,)


@app.cell
def _(
    economy: UkEconomy | None,
) -> tuple[mo.ui.dropdown | None, mo.ui.dropdown | None]:
    # Picked from the page's address, which each pick then changes
    month = month_picker(economy=economy, params=mo.query_params())
    since = since_picker(economy=economy, params=mo.query_params())
    return month, since


@app.cell
def _(
    economy: UkEconomy | None,
    month: mo.ui.dropdown | None,
    since: mo.ui.dropdown | None,
) -> None:
    uk_economy_page(economy=economy, month=month, since=since)


if __name__ == "__main__":
    app.run()
