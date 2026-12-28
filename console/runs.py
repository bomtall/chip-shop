import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Runs")

with app.setup:
    import marimo as mo

    from fryer.ui.root import console_root
    from fryer.ui.runs_page import runs_page


@app.cell
def _() -> None:
    # fryer ui names the tree to read, so the page reads no settings of its own
    runs_page(root=console_root(args=mo.cli_args()))


if __name__ == "__main__":
    app.run()
