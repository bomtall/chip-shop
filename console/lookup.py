import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Hash lookup")

with app.setup:
    import marimo as mo

    from fryer.ui.lookup_page import hash_box, lookup_page
    from fryer.ui.root import console_root


@app.cell
def _() -> tuple[mo.ui.text]:
    asked = hash_box()
    asked  # noqa: B018 - a cell shows its last expression
    return (asked,)


@app.cell
def _(asked: mo.ui.text) -> None:
    lookup_page(root=console_root(args=mo.cli_args()), asked=asked.value)


if __name__ == "__main__":
    app.run()
