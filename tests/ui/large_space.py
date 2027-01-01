from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.declaration import Column, DType
from fryer.store.objects import ObjectStore
from fryer.ui.relation import Limits, relation_of

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping
    from pathlib import Path

    import duckdb

    from fryer.core.ids import ContentHash

# Synthetic sales of two keys, each stored by its id as the store sorts it,
# with the columns a large asset's components read: money, a date, a
# category, text with a value missing, and a postcode a lookup places

LIMITS = Limits(memory_gib=1, threads=1)
DECLARED = {
    "id": Column(dtype=DType.STR),
    "price": Column(dtype=DType.I64, kind="money_gbp"),
    "date": Column(dtype=DType.DATE, kind="event_date"),
    "kind": Column(dtype=DType.STR),
    "street": Column(dtype=DType.STR),
    "postcode": Column(dtype=DType.STR, kind="postcode"),
    "new": Column(dtype=DType.BOOL),
    "share": Column(dtype=DType.F64, digits=6),
    "shape": Column(dtype=DType.GEOMETRY),
    "seen": Column(dtype=DType.DATETIME),
}
FIRST = pl.DataFrame(
    {
        "id": ["a1", "a2", "a3", "a4"],
        "price": [90_000, 250_000, 250_000, 1_500_000],
        "date": [date(2020, 1, 5), date(2020, 1, 20), date(2020, 3, 1), None],
        "kind": ["flat", "house", "house", "house"],
        "street": ["High Street", "O'Brien Road", None, "high street"],
        "postcode": ["ZZ1 1AA", "ZZ1 1AB", "ZZ9 9ZZ", "ZZ1 1AA"],
    }
)
SECOND = pl.DataFrame(
    {
        "id": ["b1", "b2", "b3"],
        "price": [310_000, None, 60_000],
        "date": [date(2021, 2, 1), date(2021, 2, 28), date(2021, 12, 31)],
        "kind": ["flat", "bungalow", None],
        "street": ["Low Lane", "Mill Lane", "Low Lane"],
        "postcode": ["ZZ1 1AB", None, "ZZ2 2AA"],
    }
)
# Each in its cell of a grid a tenth of a degree a side; ZZ9 9ZZ is known
# without a place, and ZZ2 2AA not at all
PLACES = pl.DataFrame(
    {
        "postcode": ["ZZ1 1AA", "ZZ1 1AB", "ZZ9 9ZZ"],
        "latitude": [51.51, 51.52, None],
        "longitude": [-0.11, -0.25, None],
    }
)


def stored(
    *, root: Path, frames: list[pl.DataFrame], key: str, digits: Mapping[str, int]
) -> list[ContentHash]:
    # Each frame an object, as a key of an asset is
    store = ObjectStore(root=root)
    return [
        store.put(table=frame.lazy(), primary_key=[key], digits=digits)
        for frame in frames
    ]


def sales(
    *, root: Path, connection: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyRelation:
    return relation_of(
        connection=connection,
        root=root,
        contents=stored(root=root, frames=[FIRST, SECOND], key="id", digits={}),
    )


def places(
    *, root: Path, connection: duckdb.DuckDBPyConnection
) -> duckdb.DuckDBPyRelation:
    return relation_of(
        connection=connection,
        root=root,
        contents=stored(
            root=root,
            frames=[PLACES],
            key="postcode",
            digits={"latitude": 8, "longitude": 8},
        ),
    )


class Query:
    # A page's query, as mo.query_params keeps it: each parameter's values,
    # one given as text alone, as marimo gives it

    def __init__(self, values: Mapping[str, list[str]], /) -> None:
        self.values = dict(values)

    def __iter__(self) -> Iterator[str]:
        return iter(self.values)

    def get(self, key: str, /) -> str | list[str] | None:
        if key not in self.values:
            return None
        values = self.values[key]
        return values[0] if len(values) == 1 else values

    def get_all(self, key: str, /) -> list[str]:
        return list(self.values.get(key, []))

    def set(self, key: str, value: str | list[str], /) -> None:
        self.values[key] = [value] if isinstance(value, str) else list(value)

    def remove(self, key: str, /) -> None:
        self.values.pop(key, None)
