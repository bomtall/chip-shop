from datetime import date

import polars as pl
import pytest

from fryer.derive.periods import first_of_month, first_of_quarter


def _first(*, parsed: pl.Expr) -> date:
    return pl.select(parsed).item()


@pytest.mark.parametrize(
    ("written", "first"),
    [
        ("2024-Q1", date(2024, 1, 1)),
        ("2024-Q2", date(2024, 4, 1)),
        ("2024-Q3", date(2024, 7, 1)),
        ("2024-Q4", date(2024, 10, 1)),
        ("1970-Q1", date(1970, 1, 1)),
    ],
)
def test_a_quarter_is_its_first_day(written: str, first: date) -> None:
    assert _first(parsed=first_of_quarter(period=pl.lit(written))) == first


@pytest.mark.parametrize(
    ("written", "first"),
    [
        ("2024-01", date(2024, 1, 1)),
        ("2024-05", date(2024, 5, 1)),
        ("2024-12", date(2024, 12, 1)),
    ],
)
def test_a_month_is_its_first_day(written: str, first: date) -> None:
    assert _first(parsed=first_of_month(period=pl.lit(written))) == first


def test_a_column_of_quarters_is_read_row_by_row() -> None:
    # Q4 of one year and Q1 of the next, on either side of the year's turn
    frame = pl.DataFrame({"period": ["2023-Q4", "2024-Q1"]})

    read = frame.select(first_of_quarter(period=pl.col("period")))

    assert read.to_series().to_list() == [date(2023, 10, 1), date(2024, 1, 1)]


@pytest.mark.parametrize("written", ["2024-13", "2024-1-01", "May 2024"])
def test_a_month_written_otherwise_fails(written: str) -> None:
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.select(first_of_month(period=pl.lit(written)))
