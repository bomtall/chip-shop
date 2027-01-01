from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.ui.binned import (
    ROWS,
    Bands,
    BinError,
    Span,
    brushed_bands,
    brushed_periods,
    commonest,
    histogram,
    over_time,
)
from fryer.ui.charts import OTHER
from fryer.ui.conditions import Condition, Operator
from fryer.ui.dashboard import NO_VALUE
from fryer.ui.relation import connected
from fryer.ui.written import pounds
from tests.ui.large_space import LIMITS, sales

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb

BANDS = Bands(bottom=0, top=400_000, width=100_000, written=pounds)


def _sales(*, root: Path) -> duckdb.DuckDBPyRelation:
    return sales(root=root, connection=connected(limits=LIMITS))


def _milliseconds(*, day: date) -> float:
    return datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp() * 1000


def test_a_histogram_counts_every_value_in_a_band_the_ends_holding_the_rest(
    tmp_path: Path,
) -> None:
    binned = histogram(relation=_sales(root=tmp_path), column="price", bands=BANDS)

    assert binned.rows(named=True) == [
        {"band_bottom": 0, "band_top": 100_000, "band": "Up to £100,000", ROWS: 2},
        {
            "band_bottom": 100_000,
            "band_top": 200_000,
            "band": "Over £100,000, up to £200,000",
            ROWS: 0,
        },
        {
            "band_bottom": 200_000,
            "band_top": 300_000,
            "band": "Over £200,000, up to £300,000",
            ROWS: 2,
        },
        # 310,000 and 1,500,000; the sale with no price is in no band
        {"band_bottom": 300_000, "band_top": 400_000, "band": "Over £300,000", ROWS: 2},
    ]


def test_a_value_at_a_band_s_top_is_in_that_band(tmp_path: Path) -> None:
    bands = Bands(bottom=0, top=500_000, width=250_000, written=pounds)

    binned = histogram(relation=_sales(root=tmp_path), column="price", bands=bands)

    assert binned[ROWS].to_list() == [4, 2]


@pytest.mark.parametrize(
    ("bottom", "top", "width", "said"),
    [
        (0, 100, 0, "cannot run"),
        (100, 100, 10, "cannot run"),
        (0, 100, 30, "not a whole number of bands"),
    ],
)
def test_bands_that_do_not_tile_their_range_are_refused(
    bottom: int, top: int, width: int, said: str
) -> None:
    with pytest.raises(BinError) as raised:
        Bands(bottom=bottom, top=top, width=width, written=pounds)

    assert said in str(raised.value)


def test_rows_over_time_are_counted_by_month_from_each_month_s_start(
    tmp_path: Path,
) -> None:
    counted = over_time(relation=_sales(root=tmp_path), column="date", span=Span.MONTH)

    assert counted.rows() == [
        (date(2020, 1, 1), date(2020, 2, 1), 2),
        (date(2020, 3, 1), date(2020, 4, 1), 1),
        (date(2021, 2, 1), date(2021, 3, 1), 2),
        (date(2021, 12, 1), date(2022, 1, 1), 1),
    ]


def test_rows_over_time_are_counted_by_year(tmp_path: Path) -> None:
    counted = over_time(relation=_sales(root=tmp_path), column="date", span=Span.YEAR)

    assert counted.rows() == [
        (date(2020, 1, 1), date(2021, 1, 1), 3),
        (date(2021, 1, 1), date(2022, 1, 1), 3),
    ]


def test_the_commonest_values_are_counted_with_the_rest_as_other(
    tmp_path: Path,
) -> None:
    counted = commonest(relation=_sales(root=tmp_path), column="kind", shown=2)

    # A bungalow and a sale of no kind are the rest
    assert counted.rows() == [("house", 3), ("flat", 2), (OTHER, 2)]


@pytest.mark.parametrize(
    ("shown", "rows"),
    [
        (2, [("house", 3), ("flat", 1), (OTHER, 4)]),
        (5, [("house", 3), ("flat", 1), (NO_VALUE, 1), (OTHER, 3)]),
    ],
)
def test_a_value_named_as_the_rest_or_a_missing_value_is_counted_in_the_rest(
    shown: int, rows: list[tuple[str, int]]
) -> None:
    kinds = connected(limits=LIMITS).sql(
        "SELECT * FROM (VALUES ('Other'), ('Other'), ('flat'), ('house'),"  # noqa: S608 - the test's own text
        f" ('house'), ('house'), ('{NO_VALUE}'), (NULL)) AS kinds(kind)"
    )

    counted = commonest(relation=kinds, column="kind", shown=shown)

    assert counted.rows() == rows


def test_every_value_is_counted_when_there_are_few(tmp_path: Path) -> None:
    counted = commonest(relation=_sales(root=tmp_path), column="kind", shown=5)

    # A tie broken by the value, the missing one last
    assert counted.rows() == [("house", 3), ("flat", 2), ("bungalow", 1), (NO_VALUE, 1)]


@pytest.mark.parametrize(
    ("span", "conditions"),
    [
        # Within one band, of the middle
        (
            [120_000.0, 180_000.0],
            (
                Condition(column="price", operator=Operator.ABOVE, values=(100_000,)),
                Condition(column="price", operator=Operator.UP_TO, values=(200_000,)),
            ),
        ),
        # From the first band, which holds every lower value, drawn either way
        (
            [250_000.0, -5_000.0],
            (Condition(column="price", operator=Operator.UP_TO, values=(300_000,)),),
        ),
        # Into the last band, which holds every higher value
        (
            [150_000.0, 390_000.0],
            (Condition(column="price", operator=Operator.ABOVE, values=(100_000,)),),
        ),
        ([50_000.0, 900_000.0], ()),
    ],
)
def test_a_brush_across_a_histogram_asks_for_the_bands_it_touches(
    span: list[float], conditions: tuple[Condition, ...]
) -> None:
    selected = {"band_bottom": span}

    assert brushed_bands(selected=selected, column="price", bands=BANDS) == conditions


@pytest.mark.parametrize("selected", [{}, {"band_bottom": [1.0]}, {"band_bottom": "x"}])
def test_no_brush_asks_nothing(selected: dict[str, object]) -> None:
    assert brushed_bands(selected=selected, column="price", bands=BANDS) == ()
    assert brushed_periods(selected=selected, column="date", span=Span.MONTH) == ()


@pytest.mark.parametrize(
    ("span", "ends"),
    [
        (Span.MONTH, (date(2020, 2, 1), date(2021, 1, 1))),
        (Span.YEAR, (date(2020, 1, 1), date(2021, 1, 1))),
    ],
)
def test_a_brush_over_time_asks_for_the_periods_it_touches(
    span: Span, ends: tuple[date, date]
) -> None:
    selected = {
        "start": [
            _milliseconds(day=date(2020, 12, 14)),
            _milliseconds(day=date(2020, 2, 20)),
        ]
    }

    assert brushed_periods(selected=selected, column="date", span=span) == (
        Condition(column="date", operator=Operator.FROM, values=(ends[0],)),
        Condition(column="date", operator=Operator.BELOW, values=(ends[1],)),
    )
