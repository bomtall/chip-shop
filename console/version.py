import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Versions")

with app.setup:
    import marimo as mo

    from fryer.ui.root import console_root
    from fryer.ui.version_page import key_picker, version_page


@app.cell
def _() -> tuple[mo.ui.dropdown]:
    # fryer ui names the tree to read, so the page reads no settings of its own
    picker = key_picker(root=console_root(args=mo.cli_args()))
    picker  # noqa: B018 - a cell shows its last expression
    return (picker,)


@app.cell
def _(picker: mo.ui.dropdown) -> None:
    version_page(root=console_root(args=mo.cli_args()), ref=picker.value)


if __name__ == "__main__":
    app.run()
