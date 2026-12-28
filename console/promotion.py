import marimo

__generated_with = "0.26.1"
app = marimo.App(app_title="Promotion")

with app.setup:
    import marimo as mo

    from fryer.cli.checkout import DATASETS
    from fryer.ui.promotion_page import promotion_page
    from fryer.ui.root import console_root


@app.cell
def _() -> None:
    # The proof levels are the checkout's declarations, as the console's are
    promotion_page(root=console_root(args=mo.cli_args()), datasets=DATASETS)


if __name__ == "__main__":
    app.run()
