from dataclasses import dataclass
from math import ceil
from typing import TYPE_CHECKING

import duckdb
import marimo as mo

from fryer.ui.dashboard import NO_VALUE, picker
from fryer.ui.html import html_table
from fryer.ui.relation import PLACE, columns_of, counted, fetched, quoted

if TYPE_CHECKING:
    from collections.abc import Sequence

    import polars as pl

    from fryer.ui.conditions import Value
    from fryer.ui.dashboard import Params

# A large table, a page of its rows at a time, each page and sort a query of
# its own: marimo's lazy table over a DuckDB relation hands narwhals each
# page through pyarrow, which is no dependency, and over a polars frame a
# sort collects the whole table, as the 4.6 spike found

# The parameters the address keeps a table's sort and page in
SORT = "sort"
PAGE = "page"
# Written before a sorted column for the highest first
DESCENDING = "-"
# The rows of a page, a screen or two of them
PAGE_ROWS = 50
# About how many rows a sort samples to find where its page starts, and how
# many of them before it the sort starts, as a sample only estimates it
SAMPLED = 1_000
MARGIN = 50


@dataclass(frozen=True, kw_only=True)
class Order:
    column: str
    descending: bool


@dataclass(frozen=True, kw_only=True)
class RowsPage:
    # One page of the rows, numbered from 1, and how many rows and pages
    # there are in all
    frame: pl.DataFrame
    number: int
    pages: int
    rows: int


def rows_page(
    *, relation: duckdb.DuckDBPyRelation, order: Order | None, number: int, size: int
) -> RowsPage:
    # Unsorted, the rows are read in the order they are stored, which DuckDB
    # keeps, so a page is read without sorting anything. Sorted, rows the
    # sort leaves tied are in that order too, so a row is on one page alone,
    # and only each row's place is sorted, with the column sorted by, and
    # the page's rows read after: sorted whole, a page of the full price
    # paid data past its first 100,000 rows needs more than a session's 2
    # GiB. A page past the last is the last, as the rows may have been
    # narrowed since the address was written
    rows = counted(relation=relation)
    pages = pages_in(rows=rows, size=size)
    shown_number = min(max(number, 1), pages)
    offset = (shown_number - 1) * size
    page = (
        relation.limit(size, offset=offset)
        if order is None
        else _sorted_page(
            relation=relation, order=order, size=size, offset=offset, rows=rows
        )
    )
    return RowsPage(
        frame=fetched(
            relation=page.select(_listed(columns=columns_of(relation=relation)))
        ),
        number=shown_number,
        pages=pages,
        rows=rows,
    )


def _sorted_page(
    *,
    relation: duckdb.DuckDBPyRelation,
    order: Order,
    size: int,
    offset: int,
    rows: int,
) -> duckdb.DuckDBPyRelation:
    by = ", ".join([_ordered(order=order), *(quoted(column=each) for each in PLACE)])
    after, skipped = _skipped(relation=relation, order=order, offset=offset, rows=rows)
    places = (
        after.select(_listed(columns=(order.column, *PLACE)))
        .order(by)
        .limit(size, offset=offset - skipped)
        .select(
            ", ".join(
                f"{quoted(column=each)} AS {_picked(column=each)}" for each in PLACE
            )
        )
    )
    matched = " AND ".join(
        f"{quoted(column=each)} = {_picked(column=each)}" for each in PLACE
    )
    return relation.join(places.set_alias("picked"), matched, how="semi").order(by)


def _skipped(
    *, relation: duckdb.DuckDBPyRelation, order: Order, offset: int, rows: int
) -> tuple[duckdb.DuckDBPyRelation, int]:
    # A sort keeps every row before its page, and deep into a sort of text
    # as long as the price paid data's ids the places of half its rows take
    # more than a session's 2 GiB. So the rows sorted before a value, one a
    # sample of every so many rows in each file puts a margin before the
    # page, are counted and left out: the rows after them, and how many. A
    # sample that misleads, putting more before the value than come before
    # the page, or holds too few rows, as a filter can leave it, leaves none
    stride = max(rows // SAMPLED, 1)
    position = offset // stride - MARGIN
    if position < 0:
        return relation, 0
    sampled = fetched(
        relation=relation.filter(f"{quoted(column=PLACE[1])} % {stride} = 0")
        .select(quoted(column=order.column))
        .order(_ordered(order=order))
        .limit(1, offset=position)
    )
    if sampled.is_empty():
        return relation, 0
    before = _before(order=order, value=sampled.item())
    skipped = counted(relation=relation.filter(before))
    if skipped > offset:
        return relation, 0
    held = duckdb.CoalesceOperator(before, duckdb.ConstantExpression(value=False))
    return relation.filter(~held), skipped


def _before(*, order: Order, value: Value | None) -> duckdb.Expression:
    # The rows a sort puts before every row holding the value, each with a
    # value after none, as those are last
    column = duckdb.ColumnExpression(order.column)
    if value is None:
        return column.isnotnull()
    constant = duckdb.ConstantExpression(value)
    return column > constant if order.descending else column < constant


def _listed(*, columns: Sequence[str]) -> str:
    return ", ".join(quoted(column=each) for each in columns)


def _picked(*, column: str) -> str:
    # A place as the page's rows are picked by, apart from the relation's own
    return quoted(column=f"picked:{column}")


def rows_table(*, page: RowsPage) -> str:
    # Each value shown as written, as html_table shows every cell
    return html_table(
        header=page.frame.columns,
        rows=[
            [NO_VALUE if value is None else str(value) for value in row]
            for row in page.frame.rows()
        ],
    )


def order_of(*, sort: str, columns: Sequence[str]) -> Order | None:
    # A sort as the sort picker gives it, which starts at the address's. None,
    # the rows in the order they are stored, for no sort or one of a column
    # the asset does not have
    column = sort.removeprefix(DESCENDING)
    if column not in columns:
        return None
    return Order(column=column, descending=sort.startswith(DESCENDING))


def sort_picker(*, params: Params, columns: Sequence[str]) -> mo.ui.dropdown:
    options = {"As stored": ""}
    for column in columns:
        options[f"{column}, lowest first"] = column
        options[f"{column}, highest first"] = f"{DESCENDING}{column}"
    return picker(label="Sort", options=options, params=params, name=SORT)


def page_picker(*, params: Params, pages: int) -> mo.ui.number:
    # At the address's page, or the last where the rows narrowed since
    return mo.ui.number(
        start=1,
        stop=pages,
        value=min(page_of(params=params), pages),
        label=f"Page, of {pages:,}",
        on_change=lambda number: set_page(params=params, number=number),
    )


def pages_of(*, relation: duckdb.DuckDBPyRelation, size: int) -> int:
    return pages_in(rows=counted(relation=relation), size=size)


def pages_in(*, rows: int, size: int) -> int:
    # One for no rows, an empty page
    return max(ceil(rows / size), 1)


def page_of(*, params: Params) -> int:
    # The first page for none asked, or one that is not a page's number, as
    # one of more digits than Python reads a number of
    asked = params.get(PAGE)
    if not isinstance(asked, str) or not asked.isdecimal():
        return 1
    try:
        return max(int(asked), 1)
    except ValueError:
        return 1


def set_page(*, params: Params, number: float | None) -> None:
    # None while the box is emptied, which leaves the page as it was
    if number is not None:
        params.set(PAGE, str(int(number)))


def _ordered(*, order: Order) -> str:
    # Rows without a value last, either way, as they hold nothing to order
    direction = "DESC" if order.descending else "ASC"
    return f"{quoted(column=order.column)} {direction} NULLS LAST"
