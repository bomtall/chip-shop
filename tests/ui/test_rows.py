from typing import TYPE_CHECKING

import marimo as mo
import polars as pl
import pytest

from fryer.ui.conditions import Condition, Operator, filtered
from fryer.ui.dashboard import NO_VALUE
from fryer.ui.relation import connected, counted, fetched, relation_of
from fryer.ui.rows import (
    PAGE,
    SAMPLED,
    SORT,
    Order,
    RowsPage,
    order_of,
    page_of,
    page_picker,
    pages_in,
    rows_page,
    rows_table,
    set_page,
    sort_picker,
)
from tests.ui.large_space import FIRST, LIMITS, Query, sales, stored
from tests.ui.space import read

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb

COLUMNS = tuple(FIRST.columns)


def _sales(*, root: Path) -> duckdb.DuckDBPyRelation:
    return sales(root=root, connection=connected(limits=LIMITS))


@pytest.mark.parametrize(
    ("number", "shown", "ids"),
    [
        (1, 1, ["a1", "a2", "a3"]),
        (2, 2, ["a4", "b1", "b2"]),
        (3, 3, ["b3"]),
        (9, 3, ["b3"]),
        (0, 1, ["a1", "a2", "a3"]),
    ],
)
def test_unsorted_a_page_holds_the_rows_as_stored(
    tmp_path: Path, number: int, shown: int, ids: list[str]
) -> None:
    page = rows_page(relation=_sales(root=tmp_path), order=None, number=number, size=3)

    assert page.frame["id"].to_list() == ids
    assert (page.number, page.pages, page.rows) == (shown, 3, 7)
    # Each row's place is the page's own, never shown
    assert tuple(page.frame.columns) == COLUMNS


@pytest.mark.parametrize(
    ("order", "ids"),
    [
        # The two at 250,000 in the order they are stored, and no price last
        (
            Order(column="price", descending=False),
            ["b3", "a1", "a2", "a3", "b1", "a4", "b2"],
        ),
        (
            Order(column="price", descending=True),
            ["a4", "b1", "a2", "a3", "a1", "b3", "b2"],
        ),
        (
            Order(column="kind", descending=True),
            ["a2", "a3", "a4", "a1", "b1", "b2", "b3"],
        ),
    ],
)
def test_sorted_rows_a_sort_leaves_tied_keep_their_stored_order(
    tmp_path: Path, order: Order, ids: list[str]
) -> None:
    relation = _sales(root=tmp_path)

    pages = [
        rows_page(relation=relation, order=order, number=number, size=2)
        for number in range(1, 5)
    ]

    assert [each for page in pages for each in page.frame["id"].to_list()] == ids


def _many(*, root: Path) -> duckdb.DuckDBPyRelation:
    # Four samples' worth of rows in two files: spread holds each value
    # twice, scattered, and every tenth row none; odd_out holds a high value
    # on every other row, the rows a sample of every fourth reads alone, so
    # it misleads; and parity leaves the odd rows, which such a sample
    # never reads
    count = SAMPLED * 4
    frame = pl.DataFrame(
        {
            "id": [f"r{each:05d}" for each in range(count)],
            "spread": [
                None if each % 10 == 0 else f"{each * 7919 % (count // 2):05d}"
                for each in range(count)
            ],
            "odd_out": [
                f"{'z' if each % 2 == 0 else 'a'}{each:05d}" for each in range(count)
            ],
            "parity": ["even" if each % 2 == 0 else "odd" for each in range(count)],
        }
    )
    halves = [frame.head(count // 2), frame.tail(count // 2)]
    return relation_of(
        connection=connected(limits=LIMITS),
        root=root,
        contents=stored(root=root, frames=halves, key="id", digits={}),
    )


def _expected(*, frame: pl.DataFrame, order: Order) -> list[str]:
    # Sorted whole, ties in the order stored, rows of no value last
    return (
        frame.with_row_index()
        .sort(
            [order.column, "index"],
            descending=[order.descending, False],
            nulls_last=True,
        )["id"]
        .to_list()
    )


@pytest.mark.parametrize(
    "order",
    [
        Order(column=column, descending=descending)
        for column in ("spread", "odd_out")
        for descending in (False, True)
    ],
)
@pytest.mark.parametrize("kept", [None, "odd"])
def test_a_page_anywhere_in_a_sort_holds_the_rows_a_whole_sort_puts_there(
    tmp_path: Path, order: Order, kept: str | None
) -> None:
    # A sample that places the page, misleads, or reads no row the filter
    # keeps, early in the sort, in the middle, into the rows of no value,
    # and last
    relation = _many(root=tmp_path)
    if kept is not None:
        relation = filtered(
            relation=relation,
            conditions=[
                Condition(column="parity", operator=Operator.EQUALS, values=(kept,))
            ],
        )
    expected = _expected(frame=fetched(relation=relation), order=order)

    for number in (1, 2, 41, 55, 73, 80):
        page = rows_page(relation=relation, order=order, number=number, size=50)

        start = (page.number - 1) * 50
        assert page.frame["id"].to_list() == expected[start : start + 50]


def test_a_page_deep_into_a_sort_of_long_text_is_found_within_the_cap(
    tmp_path: Path,
) -> None:
    # Sorted whole to the middle, the places of half these rows, as of the
    # full price paid data's ids, take more than the cap
    count = 200_000
    frame = pl.DataFrame(
        {
            "id": [f"r{each:06d}" for each in range(count)],
            "long": [f"{each * 7919 % count:06d}{'x' * 400}" for each in range(count)],
        }
    )
    connection = connected(limits=LIMITS)
    relation = relation_of(
        connection=connection,
        root=tmp_path,
        contents=stored(root=tmp_path, frames=[frame], key="id", digits={}),
    )
    connection.execute("SET memory_limit = '96MiB'")

    page = rows_page(
        relation=relation,
        order=Order(column="long", descending=False),
        number=count // 100,
        size=50,
    )

    assert page.frame["long"].str.head(6).to_list() == [
        f"{each:06d}" for each in range(count // 2 - 50, count // 2)
    ]


def test_a_page_of_narrowed_rows_counts_only_them(tmp_path: Path) -> None:
    narrowed = filtered(
        relation=_sales(root=tmp_path),
        conditions=[
            Condition(column="kind", operator=Operator.EQUALS, values=("flat",))
        ],
    )

    page = rows_page(
        relation=narrowed,
        order=Order(column="price", descending=True),
        number=1,
        size=50,
    )

    assert page.frame["id"].to_list() == ["b1", "a1"]
    assert (page.pages, page.rows) == (1, 2)


def test_no_rows_are_one_empty_page(tmp_path: Path) -> None:
    nothing = filtered(
        relation=_sales(root=tmp_path),
        conditions=[
            Condition(column="kind", operator=Operator.EQUALS, values=("castle",))
        ],
    )

    page = rows_page(relation=nothing, order=None, number=4, size=50)

    assert (page.number, page.pages, page.rows, page.frame.height) == (1, 1, 0, 0)


def test_a_table_shows_each_value_as_written_and_a_missing_one_as_none() -> None:
    page = RowsPage(
        frame=pl.DataFrame({"street": ["<b>A</b> & B", None], "price": [1, 2]}),
        number=1,
        pages=1,
        rows=2,
    )

    table = rows_table(page=page)

    # Markup in a value is shown, never drawn
    assert "<b>" not in table
    assert "<td><b>A</b> & B</td>" in read(drawn=mo.Html(table))
    assert f"<td>{NO_VALUE}</td>" in read(drawn=mo.Html(table))


@pytest.mark.parametrize(
    ("sort", "order"),
    [
        ("", None),
        ("price", Order(column="price", descending=False)),
        ("-price", Order(column="price", descending=True)),
        ("colour", None),
    ],
)
def test_a_sort_is_read_as_the_sort_picker_gives_it(
    sort: str, order: Order | None
) -> None:
    assert order_of(sort=sort, columns=COLUMNS) == order


def test_the_sort_picker_offers_every_column_both_ways() -> None:
    picked = sort_picker(params=Query({SORT: ["-date"]}), columns=("price", "date"))

    assert picked.options == {
        "As stored": "",
        "price, lowest first": "price",
        "price, highest first": "-price",
        "date, lowest first": "date",
        "date, highest first": "-date",
    }
    assert picked.value == "-date"


@pytest.mark.parametrize(
    ("asked", "number"),
    [
        ({}, 1),
        ({PAGE: ["7"]}, 7),
        ({PAGE: ["seven"]}, 1),
        ({PAGE: ["-2"]}, 1),
        ({PAGE: ["0"]}, 1),
        ({PAGE: ["1", "2"]}, 1),
        ({PAGE: ["1" + "0" * 5000]}, 1),
    ],
)
def test_a_page_is_read_from_the_address(
    asked: dict[str, list[str]], number: int
) -> None:
    assert page_of(params=Query(asked)) == number


@pytest.mark.parametrize(("asked", "value"), [({PAGE: ["2"]}, 2), ({PAGE: ["90"]}, 40)])
def test_the_page_picker_starts_at_the_address_s_page_or_the_last(
    asked: dict[str, list[str]], value: int
) -> None:
    picked = page_picker(params=Query(asked), pages=40)

    assert (picked.start, picked.stop, picked.value) == (1, 40, value)


def test_the_pages_are_counted_at_least_one(tmp_path: Path) -> None:
    relation = _sales(root=tmp_path)
    nothing = filtered(
        relation=relation,
        conditions=[
            Condition(column="kind", operator=Operator.EQUALS, values=("castle",))
        ],
    )

    assert [
        pages_in(rows=counted(relation=each), size=2) for each in (relation, nothing)
    ] == [4, 1]


@pytest.mark.parametrize(
    ("number", "asked"), [(3.0, {PAGE: ["3"]}), (None, {PAGE: ["2"]})]
)
def test_a_page_picked_is_kept_in_the_address(
    number: float | None, asked: dict[str, list[str]]
) -> None:
    query = Query({PAGE: ["2"]})

    set_page(params=query, number=number)

    assert query.values == asked
