import polars as pl

from fryer.derive.joined import side_by_side, with_names

ON = ("area_code", "quarter")


def test_figures_are_set_side_by_side_for_every_place_and_period_any_gives() -> None:
    prices = pl.LazyFrame(
        {"area_code": ["A", "B"], "quarter": [1, 1], "price": [1.0, 2.0]}
    )
    credit = pl.LazyFrame(
        {"area_code": ["B", "C"], "quarter": [1, 2], "credit": [3.0, 4.0]}
    )
    gaps = pl.LazyFrame({"area_code": ["C"], "quarter": [2], "gap": [5.0]})

    joined = side_by_side(frames=[prices, credit, gaps], on=ON).collect().sort(ON)

    assert joined.rows() == [
        ("A", 1, 1.0, None, None),
        ("B", 1, 2.0, 3.0, None),
        ("C", 2, None, 4.0, 5.0),
    ]


def test_a_code_named_alike_by_each_input_keeps_one_row() -> None:
    valued = pl.LazyFrame({"area_code": ["A", "B"], "value": [1.0, 2.0]})
    names = [
        pl.LazyFrame({"area_code": ["A", "A"], "area_name": ["Ay", "Ay"]}),
        pl.LazyFrame({"area_code": ["A", "B"], "area_name": ["Ay", "Bee"]}),
    ]

    named = with_names(valued=valued, names=names, on="area_code").collect()

    assert named.sort("area_code").rows() == [("A", 1.0, "Ay"), ("B", 2.0, "Bee")]


def test_a_code_named_two_ways_gets_two_rows_for_its_primary_key_to_refuse() -> None:
    valued = pl.LazyFrame({"area_code": ["A"], "value": [1.0]})
    names = [
        pl.LazyFrame({"area_code": ["A"], "area_name": ["Ay"]}),
        pl.LazyFrame({"area_code": ["A"], "area_name": ["A, the other name"]}),
    ]

    named = with_names(valued=valued, names=names, on="area_code").collect()

    assert named.sort("area_name").rows() == [
        ("A", 1.0, "A, the other name"),
        ("A", 1.0, "Ay"),
    ]
