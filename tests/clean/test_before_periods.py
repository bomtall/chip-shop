import tomllib
from typing import TYPE_CHECKING

import pytest

from fryer.clean.before_periods import before_periods
from fryer.clean.error import CleanError
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import before_periods_of
from tests.clean.homes import (
    BEFORE_YEARS,
    CODES,
    EMPHASISED,
    NAMES,
    NOTES,
    ROWS,
    SHARE,
    SINCE,
    YEARS,
    Column,
    long_rows,
    read_homes,
)
from tests.core.declarations import BEFORE, BEFORE_SPREADSHEET
from tests.core.workbooks import FORMATS

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.workbook import WorkbookFormat

DECLARED = Declaration.model_validate(tomllib.loads(BEFORE_SPREADSHEET))
# A year a release adds, and the columns before the years renamed for it
ADDED = Column(header=2018, cells=(1350, 660, 95))
MOVED_ON = (
    Column(header="2018 emphasised (dwellings)", cells=ADDED.cells),
    Column(header="Share of all homes 2018", cells=(0.64, 0.32, 0.04)),
    Column(header="Percentage change 2015 to 2018 (%)", cells=(0.13, "[x]", "[x]")),
)
# A column a release adds before the others, which reads as none of them
RANKED = Column(header="Rank in 2017", cells=(1, 2, 3))


def _parts() -> tuple[str, ...]:
    assert DECLARED.source is not None
    parts = before_periods_of(source=DECLARED.source)
    assert parts is not None
    return parts


def _rows(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    columns: Sequence[Column],
    parts: Sequence[str],
) -> list[dict[str, str | None]]:
    table = DECLARED.table
    assert table is not None
    read = read_homes(tmp_path=tmp_path, form=form, columns=columns)
    return long_rows(
        table=table,
        raw=before_periods(table=table, raw=read, parts=parts),
        unit=None,
    )


def test_the_parts_are_those_the_source_declares() -> None:
    assert _parts() == ("... emphasised", "Share of all homes", "Percentage change")
    assert "; ".join(_parts()) == BEFORE


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "before",
    [
        pytest.param(BEFORE_YEARS, id="each of them"),
        pytest.param((SINCE,), id="one of them"),
        pytest.param((SINCE, EMPHASISED, SHARE), id="in another order"),
    ],
)
def test_the_columns_before_the_periods_are_left_out(
    tmp_path: Path, form: WorkbookFormat, before: tuple[Column, ...]
) -> None:
    # Each that is there, the one headed by the latest year read by its gap,
    # and the id columns read wherever they are, the notes after the years
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *before, *YEARS, NOTES),
        parts=_parts(),
    )

    assert rows == ROWS


@pytest.mark.parametrize("form", FORMATS)
def test_columns_before_the_periods_renamed_as_the_year_moves_on_are_left_out(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a release that adds a year renames them, the first by the year that
    # heads it, with no change to the declaration
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *MOVED_ON, *YEARS, ADDED, NOTES),
        parts=_parts(),
    )

    assert [row for row in rows if row["period"] != str(ADDED.header)] == ROWS
    assert [row["value"] for row in rows if row["period"] == str(ADDED.header)] == [
        "1350",
        "660",
        "95",
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_an_id_column_that_reads_as_a_column_before_the_periods_is_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The id columns are found first, by their names, so a part that one of
    # them reads as does not leave it out
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *BEFORE_YEARS, *YEARS, NOTES),
        parts=(*_parts(), "Notes", "... name"),
    )

    assert rows == ROWS


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "columns",
    [
        pytest.param((CODES, NAMES, *YEARS, NOTES), id="left out"),
        pytest.param(
            (
                CODES,
                NAMES,
                Column(header="2017 highlighted (dwellings)", cells=EMPHASISED.cells),
                *YEARS,
                NOTES,
            ),
            id="renamed",
        ),
    ],
)
def test_a_table_with_no_column_before_its_periods_as_declared_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, columns: tuple[Column, ...]
) -> None:
    # As a renamed one would be read as a period, so the source is declared
    # again
    with pytest.raises(CleanError) as raised:
        _rows(tmp_path=tmp_path, form=form, columns=columns, parts=_parts())

    assert (
        "params.before_periods says how each column before the table's periods"
        " reads, ... emphasised; Share of all homes; Percentage change, and no"
        " header cell reads so: a release that renamed them, whose columns would"
        " be read as periods, or left them out"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("columns", "stray"),
    [
        pytest.param(
            (CODES, NAMES, YEARS[0], *BEFORE_YEARS, *YEARS[1:], NOTES),
            "2015",
            id="a period before them",
        ),
        pytest.param(
            (CODES, NAMES, EMPHASISED, YEARS[0], SHARE, SINCE, *YEARS[1:], NOTES),
            "2015",
            id="one among the periods",
        ),
        pytest.param(
            (CODES, NAMES, RANKED, *BEFORE_YEARS, *YEARS, NOTES),
            "Rank in 2017",
            id="a column added before them",
        ),
        pytest.param(
            (CODES, NAMES, EMPHASISED, RANKED, SHARE, SINCE, *YEARS, NOTES),
            "Rank in 2017",
            id="a column added among them",
        ),
        pytest.param(
            (CODES, NAMES, SHARE, SINCE, *YEARS, EMPHASISED, NOTES),
            "2015",
            id="one of them after the periods",
        ),
    ],
)
def test_a_header_cell_before_the_last_column_before_the_periods_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, columns: tuple[Column, ...], stray: str
) -> None:
    # Whether a period or not, it reads as no column before them does, so it
    # is neither read as a period nor passed over
    with pytest.raises(CleanError) as raised:
        _rows(tmp_path=tmp_path, form=form, columns=columns, parts=_parts())

    last = [column.header for column in columns if column in BEFORE_YEARS][-1]
    assert (
        f"the table's header has {stray} before {last}, the last column before its"
        " periods, and it reads as none of params.before_periods says a column"
        " before them does, ... emphasised; Share of all homes; Percentage change:"
        " a period before them, or a column a release added, which would be read"
        " as a period"
    ) in str(raised.value)
