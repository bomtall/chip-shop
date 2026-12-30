from datetime import UTC, datetime
from typing import TYPE_CHECKING

import polars as pl
from hypothesis import given
from hypothesis import strategies as st
from polars.testing import assert_frame_equal

from fryer.clean.configured import build_configured
from fryer.clean.raw_key import RawKey
from fryer.clean.repeats import number_repeats
from fryer.clean.table import clean_rows, clean_table
from fryer.core.declaration import REPEAT, Source, Table
from fryer.validate.primary_key import PrimaryKeyUnique
from fryer.validate.profiler import profile_data
from fryer.validate.validator import NO_INPUTS, Baseline, Subject

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

KEY = "all"
# Synthetic visits by quarter and area, as a pivot table's source may give a
# key on more than one row, each code of an area read as its label
HEADER = ("quarter", "area", "visits")
VISITS = {
    "primary_key": ["quarter", "area"],
    "header_row": True,
    "columns": {
        "quarter": {"dtype": "str"},
        "area": {"dtype": "str", "map": {"N": "north", "North": "north", "S": "south"}},
        "visits": {"dtype": "i64"},
    },
}
REPEATING = Table.model_validate({**VISITS, "repeats_keys": True})
UNREPEATING = Table.model_validate(VISITS)
Row = tuple[str | None, ...]
NORTH, SOUTH = ("2024 Q1", "N", "5"), ("2024 Q1", "S", "2")
NORTH_AGAIN = ("2024 Q1", "N", "3")
LATER = ("2024 Q2", "N", "5")
SOURCE = Source(
    fetch="http_file",
    url="https://data.example.org/visits.csv",
    hosts=("data.example.org",),
    terms="Synthetic test data",
)


def _raw(*, rows: Sequence[Row]) -> pl.LazyFrame:
    return pl.LazyFrame(
        list(rows), schema=dict.fromkeys(HEADER, pl.String), orient="row"
    )


def _numbered(*, rows: Sequence[Row]) -> list[int]:
    built = clean_table(table=REPEATING, raw=_raw(rows=rows), key=KEY).collect()
    return built[REPEAT].to_list()


def test_a_key_given_again_is_numbered_in_the_order_read() -> None:
    # Of one key: a row, another alike but for its count, then a copy of the first
    assert _numbered(rows=[NORTH, NORTH_AGAIN, NORTH]) == [1, 2, 3]


def test_a_whole_copy_is_kept_and_counted_as_any_other_row() -> None:
    raw = _raw(rows=[NORTH, NORTH, NORTH])

    built = clean_table(table=REPEATING, raw=raw, key=KEY).collect()

    assert built[REPEAT].to_list() == [1, 2, 3]
    assert built["visits"].to_list() == [5, 5, 5]


def test_each_key_is_numbered_from_one_wherever_its_rows_are() -> None:
    rows = [NORTH, SOUTH, LATER, NORTH_AGAIN, SOUTH, NORTH]

    assert _numbered(rows=rows) == [1, 1, 1, 2, 2, 3]


@given(order=st.permutations([NORTH, NORTH_AGAIN, NORTH, SOUTH, SOUTH, LATER, NORTH]))
def test_a_row_is_numbered_by_the_rows_of_its_key_read_before_it(
    order: list[Row],
) -> None:
    expected = [
        1 + sum(earlier[:2] == row[:2] for earlier in order[:place])
        for place, row in enumerate(order)
    ]

    assert _numbered(rows=order) == expected


def test_rows_share_a_key_as_they_are_built_not_as_they_are_written() -> None:
    # Two codes of one area are one key once mapped, so numbered, not refused
    assert _numbered(rows=[NORTH, ("2024 Q1", "North", "3")]) == [1, 2]


def test_the_column_follows_those_declared() -> None:
    built = clean_table(table=REPEATING, raw=_raw(rows=[NORTH]), key=KEY)

    assert built.collect_schema() == pl.Schema(
        {
            "quarter": pl.String,
            "area": pl.String,
            "visits": pl.Int64,
            REPEAT: pl.Int64,
        }
    )
    assert built.collect_schema().names() == list(REPEATING.built_columns())


def test_a_table_whose_source_repeats_no_key_is_built_as_before() -> None:
    raw = _raw(rows=[NORTH, NORTH_AGAIN, NORTH])
    cleaned = clean_rows(table=UNREPEATING, raw=raw, key=KEY)

    assert number_repeats(table=UNREPEATING, rows=cleaned) is cleaned
    assert_frame_equal(
        clean_table(table=UNREPEATING, raw=raw, key=KEY).collect(),
        pl.DataFrame(
            {
                "quarter": ["2024 Q1"] * 3,
                "area": ["north"] * 3,
                "visits": [5, 3, 5],
            }
        ),
    )


def _unique(*, data: pl.LazyFrame, columns: tuple[str, ...]) -> bool:
    subject = Subject(
        asset="example.visits",
        key=KEY,
        data=data,
        inputs=NO_INPUTS,
        profile=profile_data(data=data, identifiers=frozenset()),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=datetime(2025, 1, 1, tzinfo=UTC),
    )
    return PrimaryKeyUnique(columns=columns).check(subject=subject).passed


def test_the_primary_key_holds_over_the_declared_key_and_the_repeat() -> None:
    built = clean_table(table=REPEATING, raw=_raw(rows=[NORTH, SOUTH, NORTH]), key=KEY)

    assert _unique(data=built, columns=REPEATING.built_key())
    assert not _unique(data=built, columns=REPEATING.primary_key)


def test_a_file_of_text_is_numbered_in_the_order_its_rows_are_read(
    tmp_path: Path,
) -> None:
    path = tmp_path / "visits.csv"
    path.write_text(
        "quarter,area,visits\n2024 Q1,N,5\n2024 Q1,S,2\n2024 Q1,N,5\n",
        encoding="utf-8",
    )

    built = build_configured(
        table=REPEATING, raw=RawKey(path=path, source=SOURCE, key=KEY, into=tmp_path)
    ).collect()

    assert built.select("area", REPEAT).rows() == [
        ("north", 1),
        ("south", 1),
        ("north", 2),
    ]
