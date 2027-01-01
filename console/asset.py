import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Asset")

with app.setup:
    import marimo as mo

    from fryer.cli.machine import production_machine
    from fryer.ui.asset_page import AssetChoice, asset_choice, asset_page, asset_picker
    from fryer.ui.root import console_root


@app.cell
def _() -> tuple[AssetChoice]:
    # Planned from the checkout the console runs from, as fryer plan is; fryer
    # ui names the tree to read, so the page reads no settings of its own
    choice = asset_choice(
        root=console_root(args=mo.cli_args()), machine=production_machine()
    )
    return (choice,)


@app.cell
def _(choice: AssetChoice) -> tuple[mo.ui.dropdown]:
    picker = asset_picker(choice=choice)
    picker  # noqa: B018 - a cell shows its last expression
    return (picker,)


@app.cell
def _(choice: AssetChoice, picker: mo.ui.dropdown) -> None:
    asset_page(root=console_root(args=mo.cli_args()), choice=choice, asset=picker.value)


if __name__ == "__main__":
    app.run()
