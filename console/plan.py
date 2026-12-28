import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Plan")

with app.setup:
    import marimo as mo

    from fryer.cli.machine import production_machine
    from fryer.ui.plan_page import plan_page
    from fryer.ui.root import console_root


@app.cell
def _() -> None:
    # Planned from the checkout the console runs from, as fryer plan is
    plan_page(root=console_root(args=mo.cli_args()), machine=production_machine())


if __name__ == "__main__":
    app.run()
