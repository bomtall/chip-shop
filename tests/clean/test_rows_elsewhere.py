import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.error import CleanError
from fryer.clean.rows_elsewhere import rows_elsewhere
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import rows_elsewhere_of
from tests.core.declarations import ELSEWHERE_SPREADSHEET

if TYPE_CHECKING:
    from collections.abc import Sequence

DECLARED = Declaration.model_validate(tomllib.loads(ELSEWHERE_SPREADSHEET))
assert DECLARED.source is not None
TABLE = DECLARED.table
PASSED_OVER = rows_elsewhere_of(source=DECLARED.source)
# The table of a column a year as the reader gives it, before its periods are
# read as rows
HEADER = ("Area code", "Area name", "2015", "2016", "Notes")
# A row of it, each cell its text or None
Row = tuple[str | None, str | None, str | None, str | None, str | None]
READ: list[Row] = [
    ("E99000001", "Fixtureland", "1200", "1250", "[note 1]"),
    ("E99000004", "Fixture Heath", "40", None, None),
]
# Each of an area whose rows another declaration reads, a figure or a marker
ELSEWHERE: list[Row] = [
    ("E99000002", "Fixture-on-Sea", "0.5", "[x]", None),
    ("E99000003", "Fixture Vale", "0.25", "0.75", "[note 2]"),
]


def _raw(*, rows: Sequence[Row]) -> pl.LazyFrame:
    return pl.LazyFrame(
        list(rows), schema=dict.fromkeys(HEADER, pl.String), orient="row"
    )


def _read(*, rows: Sequence[Row]) -> pl.DataFrame:
    assert TABLE is not None
    assert PASSED_OVER is not None
    return rows_elsewhere(
        table=TABLE, raw=_raw(rows=rows), elsewhere=PASSED_OVER
    ).collect()


def test_a_row_another_declaration_reads_is_passed_over_by_its_label() -> None:
    # Wherever it is among the rows, which keep their order, whatever it
    # carries
    rows = [ELSEWHERE[1], READ[0], ELSEWHERE[0], READ[1]]

    assert_frame_equal(_read(rows=rows), _raw(rows=READ).collect())


def test_a_row_of_a_label_its_source_does_not_name_is_read() -> None:
    # As a measure a release adds, for the column's map to refuse
    added = ("E99000005", "Fixture Moor", "15", "16", None)
    rows = [*READ, *ELSEWHERE, added]

    assert_frame_equal(_read(rows=rows), _raw(rows=[*READ, added]).collect())


def test_a_row_whose_label_is_empty_is_read() -> None:
    # As it names no other declaration's rows, for the validators to hold
    # back its key
    unnamed = ("E99000005", None, "15", "16", None)
    rows = [*READ, unnamed, *ELSEWHERE]

    assert_frame_equal(_read(rows=rows), _raw(rows=[*READ, unnamed]).collect())


def test_a_label_no_row_gives_fails_the_build() -> None:
    # As a label declared wrong, or one a release drops or renames, would
    # pass over nothing; each is named
    with pytest.raises(CleanError) as raised:
        _read(rows=[*READ, ELSEWHERE[0]])

    assert (
        "params.rows_elsewhere names Fixture Vale, which no row of the table gives"
        " in area_name: a label declared wrong, or one a release dropped or"
        " renamed"
    ) in str(raised.value)


def test_a_label_is_read_by_any_name_of_its_column() -> None:
    # As a column a release renames is
    table = Declaration.model_validate(
        tomllib.loads(
            ELSEWHERE_SPREADSHEET.replace(
                'source_name = "Area name"\n',
                'source_name = "Area name"\nalso_named = ["Area"]\n',
                1,
            )
        )
    ).table
    assert table is not None
    assert PASSED_OVER is not None
    renamed = {"Area name": "Area"}
    raw = _raw(rows=[*READ, *ELSEWHERE]).rename(renamed)

    read = rows_elsewhere(table=table, raw=raw, elsewhere=PASSED_OVER)

    assert_frame_equal(read.collect(), _raw(rows=READ).collect().rename(renamed))


def test_a_column_the_header_lacks_leaves_the_rows_for_the_cleaning() -> None:
    # Which refuses it, as it does any declared column missing
    assert TABLE is not None
    assert PASSED_OVER is not None
    raw = _raw(rows=[*READ, *ELSEWHERE]).drop("Area name")

    read = rows_elsewhere(table=TABLE, raw=raw, elsewhere=PASSED_OVER)

    assert_frame_equal(read.collect(), raw.collect())
