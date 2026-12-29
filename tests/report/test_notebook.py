from datetime import date

import polars as pl
import pytest

from fryer.report import price_paid_by_year
from fryer.report.notebook import ReportError, notebook_table

# Synthetic sales of one year
SALES = pl.LazyFrame(
    {
        "date": [date(2023, 1, 5), date(2023, 6, 20), date(2023, 9, 1)],
        "price": [100_000, 300_000, 200_000],
    }
)


def test_a_notebook_given_its_inputs_reads_them_and_not_the_settings() -> None:
    # No settings are set, so a notebook that read through fryer.read would fail
    table = notebook_table(
        app=price_paid_by_year.app, inputs={"sales": SALES}, output="by_year"
    )

    assert table.collect().rows() == [(2023, 3, 200_000.0)]


def test_a_notebook_output_that_is_not_a_table_is_refused() -> None:
    # What the reading cell would define is a frame not yet collected, so not
    # a table the notebook made
    with pytest.raises(ReportError) as raised:
        notebook_table(
            app=price_paid_by_year.app, inputs={"sales": SALES}, output="sales"
        )

    assert "no table named sales" in str(raised.value)
