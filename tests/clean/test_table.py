from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st
from polars.testing import assert_frame_equal

from fryer.clean.error import CleanError
from fryer.clean.table import clean_table
from fryer.core.code_hash import reached_code
from fryer.core.declaration import Table

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

SRC = Path(__file__).parents[2] / "src"
KEY = "2024-05"
# A synthetic dataset using each part of the config-driven build
TABLE = Table.model_validate(
    {
        "primary_key": ["id"],
        "columns": {
            "id": {"dtype": "str", "source_name": "Sale ID"},
            "price": {"dtype": "i64"},
            "sold": {"dtype": "date", "time_format": "%Y-%m-%d %H:%M"},
            "tenure": {"dtype": "str", "map": {"F": "freehold", "L": "leasehold"}},
            "new_build": {"dtype": "bool"},
            "area": {"dtype": "f64", "digits": 6},
        },
    }
)
RAW: dict[str, list[str | None]] = {
    "Sale ID": ["s1", "s2", "s3"],
    "price": ["250000", "99950", None],
    "sold": ["2024-01-15 00:00", "2023-12-31 00:00", "2024-02-29 00:00"],
    "tenure": ["F", "L", None],
    "new_build": ["true", "false", "false"],
    "area": ["81.5", "1e2", "nan"],
}
CLEAN = pl.DataFrame(
    {
        "id": ["s1", "s2", "s3"],
        "price": [250000, 99950, None],
        "sold": [date(2024, 1, 15), date(2023, 12, 31), date(2024, 2, 29)],
        "tenure": ["freehold", "leasehold", None],
        "new_build": [True, False, False],
        "area": [81.5, 100.0, float("nan")],
    }
)


def _raw(*, columns: Mapping[str, Sequence[str | None]]) -> pl.LazyFrame:
    return pl.LazyFrame(columns, schema=dict.fromkeys(columns, pl.String))


def _refusal(*, raw: pl.LazyFrame) -> str:
    with pytest.raises(CleanError) as raised:
        clean_table(table=TABLE, raw=raw, key=KEY)
    return str(raised.value)


@given(order=st.permutations(list(RAW)))
def test_the_source_is_renamed_cast_and_mapped_into_declared_order(
    order: list[str],
) -> None:
    raw = _raw(columns={name: RAW[name] for name in order})

    assert_frame_equal(clean_table(table=TABLE, raw=raw, key=KEY).collect(), CLEAN)


RENAMED = TABLE.model_copy(
    update={
        "columns": {
            **TABLE.columns,
            "price": TABLE.columns["price"].model_copy(
                update={"also_named": ("Price Paid", "Amount")}
            ),
        }
    }
)


@pytest.mark.parametrize("header", ["price", "Price Paid", "Amount"])
def test_a_column_is_read_by_whichever_of_its_names_the_source_has(
    header: str,
) -> None:
    # So one declaration reads a release from before a rename and one after
    raw = _raw(
        columns={header if name == "price" else name: v for name, v in RAW.items()}
    )

    assert_frame_equal(clean_table(table=RENAMED, raw=raw, key=KEY).collect(), CLEAN)


def test_a_source_with_two_of_a_columns_names_is_refused() -> None:
    raw = _raw(columns={**RAW, "Amount": RAW["price"]})

    with pytest.raises(CleanError) as raised:
        clean_table(table=RENAMED, raw=raw, key=KEY)

    assert "the source has price more than once, as price, Amount" in str(raised.value)


def test_a_column_with_none_of_its_names_is_missing_by_its_source_name() -> None:
    columns = {name: values for name, values in RAW.items() if name != "price"}

    with pytest.raises(CleanError) as raised:
        clean_table(table=RENAMED, raw=_raw(columns=columns), key=KEY)

    assert "the source has no column price" in str(raised.value)


def test_a_column_missing_from_the_source_is_refused() -> None:
    columns = {name: values for name, values in RAW.items() if name != "price"}

    assert "the source has no column price" in _refusal(raw=_raw(columns=columns))


def test_a_column_under_its_own_name_instead_of_its_source_name_is_refused() -> None:
    columns = {"id" if name == "Sale ID" else name: v for name, v in RAW.items()}

    assert "Sale ID not in the table, so cannot be renamed" in _refusal(
        raw=_raw(columns=columns)
    )


def test_a_column_the_declaration_does_not_name_is_refused() -> None:
    columns = {**RAW, "agent": ["a", "b", "c"]}

    assert "the source has columns that are not declared: agent" in _refusal(
        raw=_raw(columns=columns)
    )


def test_a_column_that_is_not_text_is_refused() -> None:
    raw = _raw(columns=RAW).with_columns(pl.col("price").cast(pl.Int64))

    assert "a shape as WKB, and these columns are not: price" in _refusal(raw=raw)


def test_a_bad_value_fails_when_the_rows_are_read() -> None:
    raw = _raw(columns={**RAW, "tenure": ["F", "X", None]})

    cleaned = clean_table(table=TABLE, raw=raw, key=KEY)

    with pytest.raises(pl.exceptions.InvalidOperationError):
        cleaned.collect()


def test_the_text_a_source_writes_for_no_value_is_null_before_cleaning() -> None:
    table = Table.model_validate(
        {
            "primary_key": ["id"],
            "columns": {
                "id": {"dtype": "str"},
                "speed": {"dtype": "i64", "nulls": ["-1", "99"]},
                "road": {"dtype": "str", "map": {"1": "motorway"}, "nulls": ["-1"]},
                "area": {"dtype": "str"},
            },
        }
    )
    raw = _raw(
        columns={
            "id": ["c1", "c2", "c3"],
            "speed": ["30", "-1", "99"],
            "road": ["1", "-1", None],
            "area": ["-1", "E1", "W1"],
        }
    )

    cleaned = clean_table(table=table, raw=raw, key=KEY).collect()

    assert cleaned.rows() == [
        ("c1", 30, "motorway", "-1"),
        ("c2", None, None, "E1"),
        ("c3", None, None, "W1"),
    ]


def test_the_code_hash_follows_the_config_driven_build_and_its_utilities() -> None:
    reached = reached_code(root=SRC, entries=(clean_table.__module__,))

    assert {
        "fryer.clean.cast",
        "fryer.clean.codes",
        "fryer.clean.error",
        "fryer.clean.nulls",
        "fryer.clean.rename",
        "fryer.core.declaration",
    } <= set(reached.modules)
    assert not any(name.startswith("fryer.store") for name in reached.modules)


def test_the_config_driven_build_reaches_no_validator_vocabulary() -> None:
    # A new column kind, suite or threshold must not give every key of every
    # table a new data id, since no built row could differ
    reached = reached_code(root=SRC, entries=("fryer.clean.table",))

    core = {name for name in reached.modules if name.startswith("fryer.core")}
    assert core == {
        "fryer.core",
        "fryer.core.declaration",
        "fryer.core.frozen",
        "fryer.core.ordered",
        "fryer.core.period",
    }
    assert not any(name.startswith("fryer.validate") for name in reached.modules)


SHAPED = Table.model_validate(
    {
        "primary_key": ["id"],
        "columns": {"id": {"dtype": "str"}, "outline": {"dtype": "geometry"}},
    }
)
# A point in WKB, as a feature's shape is read
POINT = bytes.fromhex("0101000000" + "00" * 16)


def test_a_shape_is_kept_as_the_wkb_it_was_read_as() -> None:
    raw = pl.LazyFrame(
        {"id": ["a", "b"], "outline": [POINT, None]},
        schema={"id": pl.String, "outline": pl.Binary},
    )

    cleaned = clean_table(table=SHAPED, raw=raw, key=KEY).collect()

    assert cleaned["outline"].to_list() == [POINT, None]


def test_a_shape_read_as_text_is_refused() -> None:
    # As a file of text would give it, which has no shapes
    raw = _raw(columns={"id": ["a"], "outline": ["POINT (0 0)"]})

    with pytest.raises(CleanError) as raised:
        clean_table(table=SHAPED, raw=raw, key=KEY)

    assert "a shape as WKB, and these columns are not: outline" in str(raised.value)


# A table of releases that added a column in May 2024 and dropped another
# after it, as a source that changes its header between releases does
RANGED = Table.model_validate(
    {
        "primary_key": ["id"],
        "columns": {
            "id": {"dtype": "str"},
            "added": {"dtype": "i64", "first_key": "2024-05", "source_name": "New"},
            "dropped": {
                "dtype": "date",
                "last_key": "2024-05",
                "also_named": ["Old"],
            },
            "coded": {
                "dtype": "str",
                "map": {"1": "one"},
                "first_key": "2024-02",
                "last_key": "2024-02",
            },
            "flag": {"dtype": "bool", "last_key": "2024-02", "nulls": ["-"]},
        },
    }
)
RANGED_SCHEMA = {
    "id": pl.String,
    "added": pl.Int64,
    "dropped": pl.Date,
    "coded": pl.String,
    "flag": pl.Boolean,
}


@pytest.mark.parametrize(
    ("key", "columns", "row"),
    [
        (
            "2024-02",
            {"id": "a", "Old": "2024-01-31", "coded": "1", "flag": "true"},
            ("a", None, date(2024, 1, 31), "one", True),
        ),
        (
            "2024-05",
            {"id": "a", "New": "7", "dropped": "2024-01-31"},
            ("a", 7, date(2024, 1, 31), None, None),
        ),
        ("2024-08", {"id": "a", "New": "7"}, ("a", 7, None, None, None)),
    ],
)
def test_a_column_absent_from_a_key_is_null_of_its_dtype_there(
    key: str, columns: dict[str, str], row: tuple[object, ...]
) -> None:
    # So every release builds to one schema, whichever columns its file has
    raw = _raw(columns={name: [value] for name, value in columns.items()})

    cleaned = clean_table(table=RANGED, raw=raw, key=key).collect()

    assert cleaned.schema == pl.Schema(RANGED_SCHEMA)
    assert cleaned.rows() == [row]


@pytest.mark.parametrize(
    ("key", "header"),
    [
        # Before it was added, and after it was dropped, by any of its names
        ("2024-02", "New"),
        ("2024-08", "dropped"),
        ("2024-08", "Old"),
        # Under its own name, which would otherwise be replaced by its nulls
        ("2024-08", "coded"),
    ],
)
def test_a_column_a_key_has_though_declared_absent_from_it_is_refused(
    key: str, header: str
) -> None:
    columns = {"id": ["a"], "New": ["7"], header: ["x"]}

    with pytest.raises(CleanError) as raised:
        clean_table(table=RANGED, raw=_raw(columns=columns), key=key)

    assert f"the source has {header}, declared absent from key {key}" in str(
        raised.value
    )


def test_a_header_reused_by_another_column_is_read_as_that_column() -> None:
    # A release may give a dropped column's own name to a new column, which
    # renames it away, so it is not the dropped one's nulls being replaced
    reused = Table.model_validate(
        {
            "primary_key": ["id"],
            "columns": {
                "id": {"dtype": "str"},
                "code": {"dtype": "str", "source_name": "old_code", "last_key": "2021"},
                "new_code": {
                    "dtype": "str",
                    "source_name": "code",
                    "first_key": "2022",
                },
            },
        }
    )
    raw = _raw(columns={"id": ["a"], "code": ["x"]})

    cleaned = clean_table(table=reused, raw=raw, key="2022").collect()

    assert cleaned.rows() == [("a", None, "x")]


def test_a_column_a_key_should_have_but_does_not_is_refused() -> None:
    columns = {"id": ["a"], "dropped": ["2024-01-31"]}

    with pytest.raises(CleanError) as raised:
        clean_table(table=RANGED, raw=_raw(columns=columns), key="2024-05")

    assert "New not in the table, so cannot be renamed" in str(raised.value)


# A source that republishes a quarter in the layout of the day: its revision
# of August 2025 drops a column the quarter's first file and the next
# quarter's have, and writes its days another way, though its key sorts
# between theirs
REVISED = "2025-Q1-revised-2025-08-14"
REPUBLISHED = Table.model_validate(
    {
        "primary_key": ["id"],
        "columns": {
            "id": {"dtype": "str"},
            "code": {"dtype": "str", "absent_from": [REVISED]},
            "day": {"dtype": "date", "time_format_in": {REVISED: "%d/%m/%Y"}},
        },
    }
)


@pytest.mark.parametrize(
    ("key", "columns", "row"),
    [
        ("2025-Q1", {"code": "x", "day": "2025-01-31"}, ("a", "x", date(2025, 1, 31))),
        (REVISED, {"day": "31/01/2025"}, ("a", None, date(2025, 1, 31))),
        ("2025-Q2", {"code": "x", "day": "2025-04-30"}, ("a", "x", date(2025, 4, 30))),
    ],
)
def test_a_key_named_reads_its_file_as_it_is_laid_out(
    key: str, columns: dict[str, str], row: tuple[object, ...]
) -> None:
    raw = _raw(columns={"id": ["a"]} | {name: [each] for name, each in columns.items()})

    cleaned = clean_table(table=REPUBLISHED, raw=raw, key=key).collect()

    assert cleaned.schema == pl.Schema(
        {"id": pl.String, "code": pl.String, "day": pl.Date}
    )
    assert cleaned.rows() == [row]


def test_a_column_a_key_named_absent_has_is_refused() -> None:
    raw = _raw(columns={"id": ["a"], "code": ["x"], "day": ["31/01/2025"]})

    with pytest.raises(CleanError) as raised:
        clean_table(table=REPUBLISHED, raw=raw, key=REVISED)

    assert f"the source has code, declared absent from key {REVISED}" in str(
        raised.value
    )


@pytest.mark.parametrize(
    ("key", "day"), [(REVISED, "2025-01-31"), ("2025-Q2", "30/04/2025")]
)
def test_a_day_written_otherwise_than_its_key_says_is_refused(
    key: str, day: str
) -> None:
    columns = {"id": ["a"], "day": [day]} | ({} if key == REVISED else {"code": ["x"]})

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        clean_table(table=REPUBLISHED, raw=_raw(columns=columns), key=key).collect()

    assert "conversion from `str` to `date` failed in column 'day'" in str(raised.value)
