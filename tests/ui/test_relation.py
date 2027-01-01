from datetime import UTC, datetime
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.ids import ContentHash
from fryer.store.interface import StoreError
from fryer.ui.relation import (
    PLACE,
    QueryRefusedError,
    columns_of,
    connected,
    contents_of,
    counted,
    fetched,
    quoted,
    relation_of,
)
from fryer.ui.snapshot import Published
from tests.store.sample_export import synthetic_hash
from tests.ui.large_space import FIRST, LIMITS, SECOND, sales

if TYPE_CHECKING:
    from pathlib import Path


def test_a_session_is_held_to_its_limits_with_nowhere_to_spill_in_utc() -> None:
    connection = connected(limits=LIMITS)

    [settings] = connection.sql(
        "SELECT current_setting('memory_limit'), current_setting('threads'),"
        " current_setting('temp_directory'), current_setting('TimeZone')"
    ).fetchall()

    assert settings == ("1.0 GiB", 1, "", "UTC")


def test_every_key_is_read_in_order_with_each_row_s_place(tmp_path: Path) -> None:
    relation = sales(root=tmp_path, connection=connected(limits=LIMITS))

    read = fetched(relation=relation)

    assert columns_of(relation=relation) == tuple(FIRST.columns)
    assert read.select(FIRST.columns).equals(pl.concat([FIRST, SECOND]))
    assert read.select(PLACE).rows() == [
        (0, 0),
        (0, 1),
        (0, 2),
        (0, 3),
        (1, 0),
        (1, 1),
        (1, 2),
    ]


def test_a_tree_whose_path_holds_a_quote_is_read_as_a_path(tmp_path: Path) -> None:
    root = tmp_path / "it's here"

    relation = sales(root=root, connection=connected(limits=LIMITS))

    assert counted(relation=relation) == FIRST.height + SECOND.height


def test_a_key_not_in_the_tree_is_refused(tmp_path: Path) -> None:
    missing = ContentHash(synthetic_hash(label="missing"))

    with pytest.raises(StoreError) as raised:
        relation_of(
            connection=connected(limits=LIMITS), root=tmp_path, contents=[missing]
        )

    assert "no object" in str(raised.value)


def test_the_keys_of_a_published_asset_are_read_in_key_order() -> None:
    first = ContentHash(synthetic_hash(label="first"))
    second = ContentHash(synthetic_hash(label="second"))
    published = Published(
        asset="synthetic.sales",
        keys={"2021": second, "2020": first},
        frame=pl.LazyFrame(),
        built_from={},
        built_with={},
    )

    assert contents_of(published=published) == (first, second)


def test_a_query_over_a_session_s_memory_is_refused_with_a_message() -> None:
    connection = connected(limits=LIMITS)
    connection.execute("SET memory_limit = '8MiB'")
    grouped = connection.sql(
        "SELECT range % 1000000 AS each, list(range) FROM range(4000000) GROUP BY each"
    )

    with pytest.raises(QueryRefusedError) as raised:
        fetched(relation=grouped)

    assert "narrow the filters" in str(raised.value)


def test_an_answer_of_no_rows_keeps_its_columns() -> None:
    connection = connected(limits=LIMITS)

    answer = fetched(relation=connection.sql("SELECT 1 AS one WHERE false"))

    assert answer.columns == ["one"]
    assert answer.is_empty()


def test_a_datetime_is_read_in_utc_and_one_missing_keeps_its_type() -> None:
    connection = connected(limits=LIMITS)

    answer = fetched(
        relation=connection.sql(
            "SELECT TIMESTAMPTZ '2020-07-01 01:30:00+01:00' AS seen,"
            " NULL::TIMESTAMPTZ AS unseen, 'x' AS other"
        )
    )

    assert answer.rows() == [(datetime(2020, 7, 1, 0, 30, tzinfo=UTC), None, "x")]
    assert answer.schema["unseen"] == pl.Datetime("us", "UTC")


def test_a_column_is_named_in_sql_whatever_it_holds() -> None:
    assert quoted(column='say "hi"') == '"say ""hi"""'
