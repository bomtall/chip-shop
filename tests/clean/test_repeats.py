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
from fryer.core.declaration import DUPLICATE, REPEAT, Source, Table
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


def _numbered(*, rows: Sequence[Row]) -> list[tuple[int, bool]]:
    built = clean_table(table=REPEATING, raw=_raw(rows=rows), key=KEY).collect()
    return built.select(REPEAT, DUPLICATE).rows()


def test_a_key_given_again_is_numbered_in_order_and_a_whole_copy_flagged() -> None:
    # Of one key: a row, another alike but for its count, then a copy of the first
    assert _numbered(rows=[NORTH, NORTH_AGAIN, NORTH]) == [
        (1, False),
        (2, False),
        (3, True),
    ]


def test_each_whole_copy_after_the_first_is_flagged() -> None:
    assert _numbered(rows=[NORTH, NORTH, NORTH]) == [(1, False), (2, True), (3, True)]


def test_each_key_is_numbered_from_one_wherever_its_rows_are() -> None:
    rows = [NORTH, SOUTH, LATER, NORTH_AGAIN, SOUTH, NORTH]

    assert _numbered(rows=rows) == [
        (1, False),
        (1, False),
        (1, False),
        (2, False),
        (2, True),
        (3, True),
    ]


@given(order=st.permutations([NORTH, NORTH_AGAIN, NORTH, SOUTH, SOUTH, LATER, NORTH]))
def test_a_row_is_numbered_by_the_rows_of_its_key_read_before_it(
    order: list[Row],
) -> None:
    expected = [
        (
            1 + sum(earlier[:2] == row[:2] for earlier in order[:place]),
            row in order[:place],
        )
        for place, row in enumerate(order)
    ]

    assert _numbered(rows=order) == expected


def test_rows_are_alike_as_they_are_built_not_as_they_are_written() -> None:
    # Two codes of one area, and one count written two ways, are one key and
    # one row once cleaned
    assert _numbered(rows=[NORTH, ("2024 Q1", "North", "05")]) == [
        (1, False),
        (2, True),
    ]


def test_an_empty_value_is_alike_with_an_empty_value() -> None:
    held_back = ("2024 Q1", "N", None)

    assert _numbered(rows=[held_back, NORTH, held_back]) == [
        (1, False),
        (2, False),
        (3, True),
    ]


def test_floats_are_alike_as_polars_compares_them() -> None:
    # A share written two ways, two NaNs, and -0.0 and 0.0, each a pair alike
    shares = Table.model_validate(
        {
            "primary_key": ["quarter"],
            "repeats_keys": True,
            "columns": {
                "quarter": {"dtype": "str"},
                "share": {"dtype": "f64", "digits": 6},
            },
        }
    )
    raw = pl.LazyFrame(
        {
            "quarter": ["2024 Q1"] * 6,
            "share": ["1.5", "1.50", "NaN", "NaN", "-0.0", "0.0"],
        }
    )

    built = clean_table(table=shares, raw=raw, key=KEY).collect()

    assert built[DUPLICATE].to_list() == [False, True, False, True, False, True]


def test_the_two_columns_follow_those_declared() -> None:
    built = clean_table(table=REPEATING, raw=_raw(rows=[NORTH]), key=KEY)

    assert built.collect_schema() == pl.Schema(
        {
            "quarter": pl.String,
            "area": pl.String,
            "visits": pl.Int64,
            REPEAT: pl.Int64,
            DUPLICATE: pl.Boolean,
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

    assert built.select("area", REPEAT, DUPLICATE).rows() == [
        ("north", 1, False),
        ("south", 1, False),
        ("north", 2, True),
    ]
