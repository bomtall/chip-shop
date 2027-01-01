import tomllib
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Literal

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import period_rows
from fryer.core.declaration import Declaration
from tests.clean.homes import (
    CODES,
    COLUMNS,
    NAMES,
    NOTES,
    ROWS,
    YEARS,
    Column,
    long_rows,
    read_homes,
)
from tests.core.declarations import (
    FLAGGED_SPREADSHEET,
    MARKED_SPREADSHEET,
    MONTHS_SPREADSHEET,
    POUNDS_MILLION,
    WIDE_SPREADSHEET,
)
from tests.core.workbooks import FORMATS

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.declaration import Table
    from fryer.core.workbook import WorkbookFormat

# More areas than a machine has threads
MANY_AREAS = 64


@dataclass(frozen=True, kw_only=True)
class Headed:
    # A period's header cell, the period it names, and whether it gives the
    # revision's mark and the provisional one
    header: str
    period: str
    revised: bool
    provisional: bool


# Each mark alone, both, among other notes, after a line break or a unit, or
# after no space; and notes that are neither mark, in capitals, with a space
# in it, or another
HEADED = (
    Headed(header="2015 [r]", period="2015", revised=True, provisional=False),
    Headed(
        header="2016\n[p] [r] [Note 5]", period="2016", revised=True, provisional=True
    ),
    Headed(
        header="2017 (£ million)[r]", period="2017", revised=True, provisional=False
    ),
    Headed(header="2018 [R]", period="2018", revised=False, provisional=False),
    Headed(header="2019 [r ]", period="2019", revised=False, provisional=False),
    Headed(header="2020 [p]", period="2020", revised=False, provisional=True),
    Headed(header="2021", period="2021", revised=False, provisional=False),
    Headed(header="2022 [P]", period="2022", revised=False, provisional=False),
    Headed(header="2023[p][note 4]", period="2023", revised=False, provisional=True),
    Headed(header="2024 [Note 5]", period="2024", revised=False, provisional=False),
)
# Each a column of the homes' periods, one cell a figure, one a marker and one
# empty
HEADED_COLUMNS = (
    CODES,
    NAMES,
    *(Column(header=each.header, cells=(1, "[x]", None)) for each in HEADED),
    NOTES,
)


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _rows(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    columns: Sequence[Column],
    table: Table,
    unit: str | None,
) -> list[dict[str, str | None]]:
    return long_rows(
        table=table,
        raw=read_homes(tmp_path=tmp_path, form=form, columns=columns),
        unit=unit,
    )


@pytest.mark.parametrize("form", FORMATS)
def test_each_period_cell_is_a_row_of_its_id_columns_period_and_value(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # A year headed by a number or by text alike, a marker kept as text for
    # the cleaning to make null, no row for the empty cell, and the notes
    # after the years read as an id column, as the table declares them
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=COLUMNS,
        table=_table(text=WIDE_SPREADSHEET),
        unit=None,
    )

    assert rows == ROWS


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize("engine", ["in-memory", "streaming"])
def test_the_rows_come_row_by_row_and_each_rows_periods_left_to_right(
    tmp_path: Path, form: WorkbookFormat, engine: Literal["in-memory", "streaming"]
) -> None:
    # Whichever engine collects them, on however many threads: the in-memory
    # engine unpivots a period at a time, and the streaming engine a morsel of
    # rows at a time, so more areas than a machine has threads, each morsel
    # several rows, as a real table's are. Numbered downward, so the sheet's
    # order is not its keys' sorted order
    codes = tuple(f"E99{number:06}" for number in range(MANY_AREAS, 0, -1))
    years = ("2015", "2016", "2017")
    columns = (
        Column(header=CODES.header, cells=codes),
        *(Column(header=year, cells=codes) for year in years),
    )

    rows = period_rows(
        table=_table(text=WIDE_SPREADSHEET),
        raw=read_homes(tmp_path=tmp_path, form=form, columns=columns),
        unit=None,
    ).collect(engine=engine)

    assert rows.rows() == [(code, year, code) for code in codes for year in years]


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_is_named_as_its_header_cell_reads_less_its_notes(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As one line, as every header cell is, and without the notes in square
    # brackets after it, so a figure marked revised or provisional, or a note
    # renumbered, is the same period
    headers: list[str | float | date] = [
        2015.0,
        "2016\n[r] [Note 5]",
        "2017 [p]",
        "2018[r]",
        "Q1 2020 [note 3]",
        "2019 to 2020 [x]",
        "2024-25",
        "2024 Q1",
        date(2024, 1, 31),
    ]
    periods = [Column(header=header, cells=(1, 2, 3)) for header in headers]

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *periods, NOTES),
        table=_table(text=WIDE_SPREADSHEET),
        unit=None,
    )

    assert list(dict.fromkeys(row["period"] for row in rows)) == [
        "2015",
        "2016",
        "2017",
        "2018",
        "Q1 2020",
        "2019 to 2020",
        "2024-25",
        "2024 Q1",
        "2024-01-31",
    ]


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "unit",
    [pytest.param(None, id="no unit said"), pytest.param(POUNDS_MILLION, id="said")],
)
def test_a_period_is_named_as_its_header_cell_reads_less_its_unit(
    tmp_path: Path, form: WorkbookFormat, unit: str | None
) -> None:
    # With a space before it or none, or a line break, and before its notes,
    # whether the source says the unit or not; and a header that gives none
    # is read as the others are, so a release that writes it or not reads alike
    headers = [
        "2016 (£ million)",
        "2017\n(£ million)",
        "2018 (£ million) [r]",
        "2019",
        "2025(£ million)",
    ]
    periods = [Column(header=header, cells=(1, 2, 3)) for header in headers]

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *periods, NOTES),
        table=_table(text=WIDE_SPREADSHEET),
        unit=unit,
    )

    assert list(dict.fromkeys(row["period"] for row in rows)) == [
        "2016",
        "2017",
        "2018",
        "2019",
        "2025",
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_is_named_less_its_footnote_where_the_source_says_no_unit(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Whatever stands in round brackets after it, as a footnote or a word
    headers = ["2019", "2020(3)", "2021 (1,2)", "2025 (provisional) [Note 10]"]
    periods = [Column(header=header, cells=(1, 2, 3)) for header in headers]

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *periods, NOTES),
        table=_table(text=WIDE_SPREADSHEET),
        unit=None,
    )

    assert list(dict.fromkeys(row["period"] for row in rows)) == [
        "2019",
        "2020",
        "2021",
        "2025",
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_whose_header_gives_a_mark_marks_each_of_its_rows(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # In the column of each mark the table declares, revised and provisional,
    # so every figure of the period is marked, a marker's row too, as text for
    # clean_table to cast; every other note is left out, as before
    rows = long_rows(
        table=_table(text=FLAGGED_SPREADSHEET),
        raw=read_homes(tmp_path=tmp_path, form=form, columns=HEADED_COLUMNS),
        unit=None,
    )

    assert len(rows) == 2 * len(HEADED)
    assert all(
        list(row) == [*ROWS[0], "marked_revised", "marked_provisional"] for row in rows
    )
    assert {
        (row["period"], row["marked_revised"], row["marked_provisional"])
        for row in rows
    } == {
        (each.period, str(each.revised).lower(), str(each.provisional).lower())
        for each in HEADED
    }


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_whose_header_gives_a_mark_is_marked_in_its_declared_column_alone(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # A table whose source says its figures may carry the revision's mark, as
    # 16.2s's do, which declares its column and not the provisional one, so
    # [p] is a note left out, as before
    rows = long_rows(
        table=_table(text=MARKED_SPREADSHEET),
        raw=read_homes(tmp_path=tmp_path, form=form, columns=HEADED_COLUMNS),
        unit=None,
    )

    assert all(list(row) == [*ROWS[0], "marked_revised"] for row in rows)
    assert {(row["period"], row["marked_revised"]) for row in rows} == {
        (each.period, str(each.revised).lower()) for each in HEADED
    }


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_cell_of_the_name_of_a_marks_column_is_read_as_a_period(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As every header cell but the id columns is, so its cells are kept, not
    # read into the column the reader adds and lost
    named = Column(header="marked_revised", cells=(1, 2, 3))

    rows = long_rows(
        table=_table(text=FLAGGED_SPREADSHEET),
        raw=read_homes(tmp_path=tmp_path, form=form, columns=(*COLUMNS, named)),
        unit=None,
    )

    assert [row["value"] for row in rows if row["period"] == "marked_revised"] == [
        "1",
        "2",
        "3",
    ]
    assert {row["marked_revised"] for row in rows} == {"false"}


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_whose_header_gives_a_mark_is_read_as_before_without_its_column(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Where the table declares the column of neither mark, each is a note left
    # out, as every other is, and the rows are as before
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=HEADED_COLUMNS,
        table=_table(text=WIDE_SPREADSHEET),
        unit=None,
    )

    assert all(list(row) == list(ROWS[0]) for row in rows)
    assert list(dict.fromkeys(row["period"] for row in rows)) == [
        each.period for each in HEADED
    ]


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("header", "given"),
    [
        pytest.param("2025 (£ billion)", "£ billion", id="another unit"),
        pytest.param("2025 (£million)", "£million", id="the unit written otherwise"),
        pytest.param("2020(3)", "3", id="a footnote"),
        pytest.param("2025 (provisional) [r]", "provisional", id="a word"),
    ],
)
def test_a_period_headed_in_another_unit_than_the_source_says_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, header: str, given: str
) -> None:
    # As its figures would mean something else, beside the others or alone,
    # and what is not the unit cannot be told from another unit
    other = Column(header=header, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(
                CODES,
                NAMES,
                Column(header="2016 (£ million)", cells=(1, 2, 3)),
                other,
            ),
            table=_table(text=WIDE_SPREADSHEET),
            unit=POUNDS_MILLION,
        )

    assert (
        f"the table's header has a period {header} in {given}, where the source"
        f" says its figures are in {POUNDS_MILLION}: a release in another unit"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "header",
    [
        pytest.param("2015 (£ million", id="a bracket left open"),
        pytest.param("2015 £ million)", id="a bracket never opened"),
        pytest.param("(£ million) 2015", id="a unit before the period"),
        pytest.param("2019 (to) 2020", id="a bracket within the period"),
        pytest.param("2015 (£ million) (3)", id="two after the period"),
        pytest.param("2015 ((3))", id="a bracket within a bracket"),
        pytest.param("2015 ( )", id="nothing within"),
    ],
)
def test_a_period_header_whose_round_brackets_are_not_one_after_it_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, header: str
) -> None:
    # Rather than read into the period, or a part of it left out
    odd = Column(header=header, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, odd),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert (
        f"the table's header has a period {header} whose round brackets are not"
        " one unit or footnote after it, closed"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize("header", ["(£ million)", "(3) [r]"])
def test_a_period_header_of_a_unit_or_footnote_alone_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, header: str
) -> None:
    alone = Column(header=header, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, alone),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert (
        f"the table's header has a period {header} of a unit or footnote alone"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "header",
    [
        pytest.param("2015 [note 5", id="a note left open"),
        pytest.param("2015 note 5]", id="a note never opened"),
        pytest.param("[r] 2015", id="a note before the period"),
        pytest.param("2019 [to] 2020", id="a bracket within the period"),
        pytest.param("2015 [r] provisional", id="text after a note"),
        pytest.param("2015 [[r]]", id="a note within a note"),
    ],
)
def test_a_period_header_whose_brackets_are_not_notes_after_it_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, header: str
) -> None:
    # Rather than read into the period, or a part of it left out
    odd = Column(header=header, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, odd),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert (
        f"the table's header has a period {header} whose square brackets are not"
        " notes after it"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_header_of_notes_alone_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    notes = Column(header="[r] [note 5]", cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, notes),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert "the table's header has a period [r] [note 5] of notes alone" in str(
        raised.value
    )


@pytest.mark.parametrize("form", FORMATS)
def test_an_id_column_is_found_by_any_of_its_names(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # So a release that renames one, declared, is read as before
    text = WIDE_SPREADSHEET.replace(
        'source_name = "Area name"\n',
        'source_name = "Area name"\nalso_named = ["Area"]\n',
    )
    renamed = Column(header="Area", cells=NAMES.cells)

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, renamed, *YEARS, NOTES),
        table=_table(text=text),
        unit=None,
    )

    assert {row["period"] for row in rows} == {"2015", "2016", "2017"}
    assert {row["Area"] for row in rows} == set(NAMES.cells)


@pytest.mark.parametrize("form", FORMATS)
def test_an_id_column_whose_header_gives_a_note_is_read_by_its_name_as_it_is(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Its notes are left in, as the declaration names it, and only a period's
    # are left out
    header = "Area name [note 1]"
    text = WIDE_SPREADSHEET.replace(
        'source_name = "Area name"\n', f'source_name = "{header}"\n'
    )
    noted = Column(header=header, cells=NAMES.cells)

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, noted, *YEARS, NOTES),
        table=_table(text=text),
        unit=None,
    )

    assert {row["period"] for row in rows} == {"2015", "2016", "2017"}
    assert {row[header] for row in rows} == set(NAMES.cells)


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_of_id_columns_alone_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, NOTES),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert "the table's header has no period column" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_two_period_columns_of_one_name_fail_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # One headed by a number and one by text, read alike, so neither's values
    # are taken for the period's
    again = Column(header=2017, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, again),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert "the table's header names more than one column 2017" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_two_periods_of_one_name_once_their_notes_are_left_out_fail_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a year given again, revised, beside the first
    again = (
        Column(header="2015 [r]", cells=(1, 2, 3)),
        Column(header="2016 [p]", cells=(1, 2, 3)),
        Column(header="2016 [r]", cells=(1, 2, 3)),
    )

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, *again),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert (
        "the table's header names more than one period once their notes or units"
        " are left out: 2015 from 2015, 2015 [r]; 2016 from 2016, 2016 [p],"
        " 2016 [r]"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_two_periods_of_one_name_once_their_units_are_left_out_fail_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a year given again in its unit, beside the first, given in none
    again = Column(header="2015 (£ million)", cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, again),
            table=_table(text=WIDE_SPREADSHEET),
            unit=POUNDS_MILLION,
        )

    assert (
        "the table's header names more than one period once their notes or units"
        " are left out: 2015 from 2015, 2015 (£ million)"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("header", "period"),
    [
        ("period", "period"),
        ("value", "value"),
        ("value [note 2]", "value"),
        ("value (£ million)", "value"),
        # The two columns the reader adds beside them for a period of a second
        # kind, which a table that declares them reads from no header cell
        ("period_month", "period_month"),
        ("month_named [p]", "month_named"),
    ],
)
def test_a_period_named_as_a_column_the_reader_adds_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, header: str, period: str
) -> None:
    # As a table already long would, declared as a table of periods, its
    # notes and unit left out as a period's are
    named = Column(header=header, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, named, NOTES),
            table=_table(text=MONTHS_SPREADSHEET),
            unit=None,
        )

    assert (
        "the table's header has a period of a name the reader gives a column it"
        f" adds: {period}, headed {header}"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_whose_period_cells_are_all_empty_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Its rows hold their ids alone, so it would build to no rows at all, as a
    # release whose values are left out would
    empty = tuple(
        Column(header=year.header, cells=(None,) * len(year.cells)) for year in YEARS
    )

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, *empty, NOTES),
            table=_table(text=WIDE_SPREADSHEET),
            unit=None,
        )

    assert "the table has no rows: every one of its period cells is empty" in str(
        raised.value
    )
