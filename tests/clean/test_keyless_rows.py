import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.error import CleanError
from fryer.clean.keyless_rows import keyless_rows
from fryer.core.declaration import Declaration, Table
from tests.core.declarations import KEYLESS, KEYLESS_SPREADSHEET

if TYPE_CHECKING:
    from collections.abc import Sequence

TABLE = Declaration.model_validate(tomllib.loads(KEYLESS_SPREADSHEET)).table
HEADER = ("Site", "Month", "Visits [note 1]", "Share of total")
# A row as the reader gives it, each cell its text or None
Row = tuple[str | None, str | None, str | None, str | None]
KEPT: list[Row] = [
    ("Fixtureland Museum", "2024-01-01", "1200", "0.25"),
    # Nothing carried, but under a key, so kept as the source gives it
    ("Fixture-on-Sea Gallery", "2024-01-01", "0", "0"),
]
# No site, and every figure 0 or empty, as many as the source counts
NOTHING: list[Row] = [
    (None, "2024-01-01", "0", None),
    (None, "2024-02-01", None, None),
]


def _raw(*, rows: Sequence[Row]) -> pl.LazyFrame:
    return pl.LazyFrame(
        list(rows), schema=dict.fromkeys(HEADER, pl.String), orient="row"
    )


def _read(*, rows: Sequence[Row], count: int) -> pl.DataFrame:
    assert TABLE is not None
    return keyless_rows(table=TABLE, raw=_raw(rows=rows), count=count).collect()


def test_a_row_with_no_key_that_carries_nothing_is_passed_over() -> None:
    # Wherever it is among the rows, which keep their order
    rows = [KEPT[0], NOTHING[0], KEPT[1], NOTHING[1]]

    assert_frame_equal(_read(rows=rows, count=KEYLESS), _raw(rows=KEPT).collect())


def test_an_empty_cell_in_any_column_of_the_key_names_no_key() -> None:
    # As a month left empty does
    rows = [*KEPT, ("Fixtureland Museum", None, "0", None), NOTHING[0]]

    assert_frame_equal(_read(rows=rows, count=KEYLESS), _raw(rows=KEPT).collect())


@pytest.mark.parametrize(
    "row",
    [
        pytest.param((None, "2024-03-01", "15", None), id="a count"),
        pytest.param((None, "2024-03-01", None, "0.5"), id="a share"),
        pytest.param((None, "2024-03-01", "[x]", None), id="a marker"),
    ],
)
def test_a_row_with_no_key_that_carries_a_figure_is_kept(row: Row) -> None:
    # For the validators to hold back its key, so no figure is passed over,
    # and not counted among those that carry nothing
    rows = [*KEPT, *NOTHING, row]

    assert_frame_equal(
        _read(rows=rows, count=KEYLESS), _raw(rows=[*KEPT, row]).collect()
    )


# What the refusal of a count that is not the source's says first
MISCOUNTED = (
    f"params.keyless_rows is {KEYLESS}, the rows of the table that have an empty"
    " cell in their key and carry nothing, each figure empty or 0, and"
)


def test_fewer_such_rows_than_the_source_counts_fail_the_build() -> None:
    # As a release that fills one in gives
    with pytest.raises(CleanError) as raised:
        _read(rows=[*KEPT, NOTHING[0]], count=KEYLESS)

    message = str(raised.value)
    assert f"{MISCOUNTED} 1 does: a release that writes another" in message
    assert "past those counted" not in message


def test_more_such_rows_than_the_source_counts_fail_the_build_naming_one() -> None:
    # The first past those counted, by its key's cells, so it is found among
    # many rows
    rows = [
        *KEPT,
        *NOTHING,
        (None, "2024-05-01", "0", None),
        ("Fixtureland Museum", None, None, None),
    ]

    with pytest.raises(CleanError) as raised:
        _read(rows=rows, count=KEYLESS)

    assert (
        f"{MISCOUNTED} 4 do: a release that writes another such row, or fills one"
        " in; the first past those counted has Site: empty; Month: 2024-05-01"
    ) in str(raised.value)


def test_a_key_column_the_header_lacks_is_left_for_the_cleaning() -> None:
    # Which refuses it, as it does any declared column missing
    raw = _raw(rows=[*KEPT, *NOTHING]).drop("Site")
    assert TABLE is not None

    read = keyless_rows(table=TABLE, raw=raw, count=KEYLESS).collect()

    assert_frame_equal(read, raw.collect())


def test_a_table_of_no_figures_has_rows_that_carry_nothing() -> None:
    # Its labels are no figures, as a route beside an empty port is not
    table = Table.model_validate(
        {
            "primary_key": ["site"],
            "header_row": True,
            "columns": {
                "site": {"dtype": "str", "source_name": "Site"},
                "notes": {"dtype": "str", "source_name": "Notes"},
            },
        }
    )
    raw = pl.LazyFrame({"Site": ["Fixtureland Museum", None], "Notes": ["a", "b"]})

    read = keyless_rows(table=table, raw=raw, count=1).collect()

    assert read.to_dict(as_series=False) == {
        "Site": ["Fixtureland Museum"],
        "Notes": ["a"],
    }
