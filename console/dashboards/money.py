import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Money, prices and property")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.money_page import (
        Money,
        economy_picker,
        member_picker,
        money,
        money_page,
    )
    from fryer.ui.root import console_root


@app.cell
def _() -> tuple[Money | None]:
    # fryer ui names the tree to read, so the page reads no settings of its
    # own; the panels are read once a session, the figures they are checked
    # against from this checkout's declarations
    panels = money(root=console_root(args=mo.cli_args()), datasets=DATASETS)
    return (panels,)


@app.cell
def _(
    panels: Money | None,
) -> tuple[mo.ui.dropdown | None, mo.ui.dropdown | None]:
    # Picked from the page's address, which each pick then changes
    economy = economy_picker(money=panels, params=mo.query_params())
    member = member_picker(money=panels, params=mo.query_params())
    return economy, member


@app.cell
def _(
    panels: Money | None,
    economy: mo.ui.dropdown | None,
    member: mo.ui.dropdown | None,
) -> None:
    money_page(money=panels, economy=economy, member=member)


if __name__ == "__main__":
    app.run()
