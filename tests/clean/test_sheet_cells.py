import math
import struct
from datetime import date, datetime, time
from typing import NoReturn

import fastexcel
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.clean.error import CleanError
from fryer.clean.sheet_cells import SheetCells, number_text, sheet_cells
from fryer.core.sheet_layout import cell_at
from fryer.core.workbook import WorkbookFormat, open_workbook
from tests.core.workbooks import (
    DATE_STYLE,
    DATEMODE,
    DATETIME_STYLE,
    EPOCH,
    FORMATS,
    RECORD_LIMIT,
    TIME_STYLE,
    Crafted,
    Duration,
    Error,
    Formula,
    Markup,
    Sheet,
    Value,
    changed,
    days_since_epoch,
    workbook,
    xls,
)

SHEET = "Table 1"
AFTERNOON = datetime(2024, 1, 31, 12, 30, 5)  # noqa: DTZ001 - a sheet's time has no zone
MIDNIGHT = datetime(2024, 1, 31)  # noqa: DTZ001 - a sheet's time has no zone
# Where the first cell holding anything is, past rows and columns of nothing
FIRST_COLUMN, LAST_ROW = 3, 9
# Each kind of cell a statistics table holds, and the text it reads as in
# either format
READ_AS: dict[str, tuple[Value, str | None]] = {
    "A1": ("Area name", "Area name"),
    "A2": ("Fixture St. Mary's", "Fixture St. Mary's"),
    # Codes and markers stay text, as written, however they would read
    "A3": ("007", "007"),
    "A4": ("[x]", "[x]"),
    "A5": ("..", ".."),
    "A6": (":", ":"),
    "A7": ("TRUE", "TRUE"),
    "A8": ("0.30000000000000004", "0.30000000000000004"),
    "A9": ("502", "502"),
    # A number as stored, in full, which fastexcel's own text rounds
    "B1": (0.30000000000000004, "0.30000000000000004"),
    "B2": (12345678.96, "12345678.96"),
    "B3": (1e-7, "0.0000001"),
    "B4": (1.5e-12, "0.0000000000015"),
    "B5": (1e20, "100000000000000000000"),
    "B6": (10.0, "10"),
    "B7": (2024, "2024"),
    "B8": (-0.0, "-0"),
    "B9": (-12.5, "-12.5"),
    "C1": (True, "true"),
    "C2": (False, "false"),
    "C3": (1, "1"),
    "C4": (0, "0"),
    # The value a formula's file keeps for it
    "C5": (Formula(formula="B6*2", value=20.0), "20"),
    "C6": (Formula(formula="B1*2", value=0.6000000000000001), "0.6000000000000001"),
    "D1": (date(2024, 1, 31), "2024-01-31"),
    "D2": (AFTERNOON, "2024-01-31T12:30:05"),
    # What shows nothing is nothing
    "D3": ("   ", None),
    "D4": ("\n", None),
    "D5": ("\t", None),
    "D6": ("\xa0", None),
    "D7": (" \t\r\n\xa0 ", None),
    # The whitespace at either end of a text is left out, of each kind and of
    # several together, and what is between kept as written
    "E1": (" Fixtureland ", "Fixtureland"),
    "E2": ("\tFixture Vale\t", "Fixture Vale"),
    "E3": ("\nWave 84\n", "Wave 84"),
    "E4": ("\r\n[x]\r\n", "[x]"),
    "E5": ("\xa00 - 9\xa0", "0 - 9"),
    "E6": ("\xa0\t 1200 \n", "1200"),
    "E7": (" Wave  84\tthen\n85 ", "Wave  84\tthen\n85"),
}
# The same whitespace as LibreOffice writes it in an ODS cell, as elements of
# its paragraphs, or a paragraph after the text, which calamine reads as the
# characters they stand for
MARKED: dict[str, tuple[Markup, str | None]] = {
    "A1": (Markup(xml="<text:p><text:s/>Fixtureland<text:s/></text:p>"), "Fixtureland"),
    "A2": (
        Markup(xml='<text:p><text:s text:c="3"/>Fixture Vale<text:tab/></text:p>'),
        "Fixture Vale",
    ),
    "A3": (Markup(xml="<text:p><text:tab/>[x]<text:line-break/></text:p>"), "[x]"),
    "A4": (Markup(xml="<text:p>0 - 9<text:s/></text:p><text:p/>"), "0 - 9"),
    "A5": (Markup(xml="<text:p>Wave<text:s/> 84<text:s/></text:p>"), "Wave  84"),
    "A6": (Markup(xml="<text:p><text:tab/><text:s/></text:p>"), None),
    "A7": (Markup(xml="<text:p><text:line-break/></text:p><text:p/>"), None),
}


def _cells(*, form: WorkbookFormat, cells: dict[str, Value]) -> SheetCells:
    data = workbook(
        form=form,
        sheets=[
            Sheet(name="Cover", cells={"A1": "Cover"}),
            Sheet(name=SHEET, cells=cells),
        ],
    )
    return sheet_cells(workbook=open_workbook(data=data), sheet=SHEET)


def _text(*, cells: SheetCells, reference: str) -> str | None:
    return cells.text(cell=cell_at(reference=reference))


@pytest.mark.parametrize("form", FORMATS)
def test_each_kind_of_cell_reads_as_its_text(form: WorkbookFormat) -> None:
    cells = _cells(form=form, cells={ref: value for ref, (value, _) in READ_AS.items()})

    assert {
        reference: _text(cells=cells, reference=reference) for reference in READ_AS
    } == {reference: text for reference, (_, text) in READ_AS.items()}


def test_whitespace_libreoffice_writes_as_markup_is_left_out_of_an_ods_cell() -> None:
    cells = _cells(
        form=WorkbookFormat.ODS,
        cells={reference: value for reference, (value, _) in MARKED.items()},
    )

    assert {
        reference: _text(cells=cells, reference=reference) for reference in MARKED
    } == {reference: text for reference, (_, text) in MARKED.items()}


def test_an_xls_files_text_reads_as_written_across_the_records_it_runs_on_into() -> (
    None
):
    # More text than one record holds, so the shared strings run on into
    # CONTINUE records, twice or more
    texts: dict[str, Value] = {
        f"A{row}": f"Fixture text {row:04} of the long list" for row in range(1, 301)
    }
    written = sum(3 + 2 * len(str(text)) for text in texts.values())
    assert written > 2 * RECORD_LIMIT

    cells = _cells(form=WorkbookFormat.XLS, cells=texts)

    assert {
        reference: _text(cells=cells, reference=reference) for reference in texts
    } == texts


@pytest.mark.parametrize(
    ("form", "text"),
    [
        (WorkbookFormat.XLSX, "2024-01-31"),
        (WorkbookFormat.ODS, "2024-01-31T00:00:00"),
        (WorkbookFormat.XLS, "2024-01-31"),
    ],
    ids=["xlsx", "ods", "xls"],
)
def test_a_date_and_time_at_midnight_reads_as_its_file_has_it(
    form: WorkbookFormat, text: str
) -> None:
    # An XLSX or XLS date is a number, which says nothing of whether it has a
    # time, so one at midnight is a date; an ODS file writes its own text
    cells = _cells(form=form, cells={"A1": MIDNIGHT})

    assert _text(cells=cells, reference="A1") == text


@pytest.mark.parametrize("form", FORMATS)
def test_each_cell_keeps_its_place_on_the_sheet(form: WorkbookFormat) -> None:
    # The first rows and columns hold nothing, which fastexcel would skip
    cells = _cells(form=form, cells={"C3": "Title", "D5": 1.5, "E9": "last"})

    assert cells.first_column == FIRST_COLUMN
    assert cells.height == LAST_ROW
    assert _text(cells=cells, reference="C3") == "Title"
    assert _text(cells=cells, reference="D5") == "1.5"
    assert _text(cells=cells, reference="E9") == "last"
    # Outside what holds anything, nothing
    assert cells.column(number=1) == (None,) * LAST_ROW
    assert _text(cells=cells, reference="F2") is None
    assert _text(cells=cells, reference="C10") is None


@pytest.mark.parametrize("form", FORMATS)
def test_an_empty_sheet_holds_nothing(form: WorkbookFormat) -> None:
    cells = _cells(form=form, cells={})

    assert cells == SheetCells(first_column=1, height=0, columns=())
    assert _text(cells=cells, reference="A1") is None


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize("text", ["#N/A", "#DIV/0!", "#REF!", "Err:502"])
def test_the_text_of_an_error_fails_the_build(form: WorkbookFormat, text: str) -> None:
    # As an ODS file keeps a formula's error, and as anyone might type it
    with pytest.raises(CleanError) as raised:
        _cells(form=form, cells={"A1": "Rate", "B2": text})

    assert f"B2 of sheet {SHEET} holds the error {text}" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_the_text_of_an_error_with_whitespace_about_it_fails_the_build(
    form: WorkbookFormat,
) -> None:
    # As it reads as the error once its ends are left out
    with pytest.raises(CleanError) as raised:
        _cells(form=form, cells={"A1": "Rate", "B2": " #N/A\t"})

    assert f"B2 of sheet {SHEET} holds the error #N/A" in str(raised.value)


def test_an_ods_error_fails_the_build() -> None:
    with pytest.raises(CleanError) as raised:
        _cells(form=WorkbookFormat.ODS, cells={"C4": Error(text="#N/A")})

    assert f"C4 of sheet {SHEET} holds the error #N/A" in str(raised.value)


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
def test_an_error_reads_as_empty_here_for_the_table_reader_to_find(
    form: WorkbookFormat,
) -> None:
    # fastexcel reads it as empty; fryer.clean.unread_cells finds it in an
    # XLSX file's XML, and fryer.clean.xls_unread by an XLS file's cell types
    cells = _cells(form=form, cells={"A1": Error(text="#N/A"), "B1": 1})

    assert _text(cells=cells, reference="A1") is None


@pytest.mark.parametrize(
    "cell",
    [Duration(text="PT08H34M00S"), Duration(text="PT1H"), time(12, 30, 5)],
    ids=["in full", "in part", "a time of day"],
)
def test_an_ods_time_reads_as_empty_here_for_the_table_reader_to_refuse(
    cell: Value,
) -> None:
    # fastexcel gives it no text; fryer.clean.ods_unread finds every one
    cells = _cells(form=WorkbookFormat.ODS, cells={"A1": "Time", "B3": cell})

    assert _text(cells=cells, reference="B3") is None


# A time of day alone, as written, and the text it reads as in XLSX and XLS
TIMES_OF_DAY = [
    (time(12, 30, 5), "12:30:05"),
    (time(0, 0), "00:00:00"),
    (time(23, 59, 59), "23:59:59"),
    (time(12, 30, 5, 500_000), "12:30:05.500"),
]


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
@pytest.mark.parametrize(("when", "text"), TIMES_OF_DAY, ids=str)
def test_a_time_of_day_reads_as_its_time(
    form: WorkbookFormat, when: time, text: str
) -> None:
    # Not as a date on 1899-12-31, day 0, which is no date
    cells = _cells(form=form, cells={"A1": "Time", "B2": when})

    assert _text(cells=cells, reference="B2") == text


@pytest.mark.parametrize(
    ("style", "days", "text"),
    [
        (DATETIME_STYLE, "0.5", "12:00:00"),
        (DATE_STYLE, "0", "00:00:00"),
        (DATE_STYLE, "0.25", "06:00:00"),
        (TIME_STYLE, "1.5", "1900-01-01T12:00:00"),
        (DATE_STYLE, "1", "1900-01-01"),
    ],
    ids=["a date and time", "a date", "a date with a time", "past a day", "day 1"],
)
def test_a_number_styled_as_a_date_under_a_day_reads_as_a_time_of_day(
    style: int, days: str, text: str
) -> None:
    # Whatever it is styled as, as openpyxl and xlrd read one, and a day or
    # more, whatever its style, as the date it is
    cell = Crafted(attributes=f's="{style}"', xml=f"<v>{days}</v>")

    cells = _cells(form=WorkbookFormat.XLSX, cells={"A1": "Time", "B2": cell})

    assert _text(cells=cells, reference="B2") == text


def _counting_from_1904(*, form: WorkbookFormat, cells: dict[str, Value]) -> SheetCells:
    # The sheet's workbook made one that counts its days from 1904, as a
    # file's own flag says
    data = workbook(form=form, sheets=[Sheet(name=SHEET, cells=cells)])
    match form:
        case WorkbookFormat.XLSX:
            data = changed(
                data=data,
                member="xl/workbook.xml",
                old="<sheets>",
                new='<workbookPr date1904="1"/><sheets>',
            )
        case _:
            mode = struct.pack("<3H", DATEMODE, 2, 0)
            assert data.count(mode) == 1
            data = data.replace(mode, struct.pack("<3H", DATEMODE, 2, 1))
    return sheet_cells(workbook=open_workbook(data=data), sheet=SHEET)


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
@pytest.mark.parametrize(
    "cell",
    [
        EPOCH.date(),
        datetime(1899, 12, 30, 12),  # noqa: DTZ001 - a sheet's time has no zone
        time(12, 30, 5),
    ],
    ids=["day 0", "half a day", "a time of day"],
)
def test_a_number_under_a_day_in_a_file_counting_from_1904_fails_the_build(
    form: WorkbookFormat, cell: Value
) -> None:
    # Day 0 of such a file is 1904-01-01, which Excel shows as a date, so a
    # time of day and a date that day are told apart only by the cell's style
    with pytest.raises(CleanError) as raised:
        _counting_from_1904(form=form, cells={"A1": "Time", "B2": cell})

    assert (
        f"B2 of sheet {SHEET} holds a time of day or a date on 1904-01-01, day 0 of"
        " a file that counts from 1904, which are told apart only by its style"
    ) in str(raised.value)


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
def test_a_day_or_more_in_a_file_counting_from_1904_reads_as_its_date(
    form: WorkbookFormat,
) -> None:
    # A day and a half on from 1904-01-01, as the file counts
    when = datetime(1899, 12, 31, 12)  # noqa: DTZ001 - a sheet's time has no zone

    cells = _counting_from_1904(form=form, cells={"A1": "Time", "B2": when})

    assert _text(cells=cells, reference="B2") == "1904-01-02T12:00:00"


def _not_finite(*, shown: str) -> str:
    return f"B2 of sheet {SHEET} holds the value {shown}, which is no finite number"


@pytest.mark.parametrize(
    ("written", "shown"),
    [
        ("nan", "NaN"),
        ("NaN", "NaN"),
        ("-nan", "NaN"),
        ("inf", "Infinity"),
        ("-INF", "-Infinity"),
        ("infinity", "Infinity"),
        ("1e999", "Infinity"),
    ],
)
@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.ODS])
def test_a_number_that_is_not_finite_fails_the_build(
    form: WorkbookFormat, written: str, shown: str
) -> None:
    # As a crafted file may hold it, which fastexcel reads as NaN or infinity
    cell = (
        Crafted(attributes="", xml=f"<v>{written}</v>")
        if form == WorkbookFormat.XLSX
        else Crafted(
            attributes=f'office:value-type="float" office:value="{written}"',
            xml="<text:p>1</text:p>",
        )
    )

    with pytest.raises(CleanError) as raised:
        _cells(form=form, cells={"A1": "Rate", "B2": cell})

    assert _not_finite(shown=shown) in str(raised.value)


@pytest.mark.parametrize(
    ("value", "shown"),
    [(math.nan, "NaN"), (math.inf, "Infinity"), (-math.inf, "-Infinity")],
    ids=str,
)
def test_an_xls_number_that_is_not_finite_fails_the_build(
    value: float, shown: str
) -> None:
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", "B2": 7.25})])
    written = struct.pack("<d", 7.25)
    assert data.count(written) == 1

    changed_number = data.replace(written, struct.pack("<d", value))
    with pytest.raises(CleanError) as raised:
        sheet_cells(workbook=open_workbook(data=changed_number), sheet=SHEET)

    assert _not_finite(shown=shown) in str(raised.value)


@pytest.mark.parametrize("style", [DATE_STYLE, DATETIME_STYLE], ids=["date", "time"])
@pytest.mark.parametrize(
    "days",
    # Past the years chrono holds, some 95 million days either side of 1900,
    # whose text fastexcel gives as none, then past the 999,999,999 days of
    # Python's timedelta, which overflowed, and on towards the largest double
    ["1e8", "1e9", "1e20", "1e308", "-1e8", "-1e9", "-1e11"],
)
def test_an_xlsx_date_too_far_from_1900_to_be_written_fails_the_build(
    style: int, days: str
) -> None:
    # A number styled as a date, as a crafted file may hold it
    cell = Crafted(attributes=f's="{style}"', xml=f"<v>{days}</v>")

    with pytest.raises(CleanError) as raised:
        _cells(form=WorkbookFormat.XLSX, cells={"A1": "Date", "B2": cell})

    assert f"B2 of sheet {SHEET} holds a date too far from 1900 to be written" in (
        str(raised.value)
    )


@pytest.mark.parametrize("days", ["-1e12", "-1e308"])
def test_an_xlsx_date_too_far_before_1900_to_hold_fails_the_build(days: str) -> None:
    # Too many milliseconds for fastexcel to count, which it panics on, as
    # Rust does, saying nothing of which cell
    cell = Crafted(attributes=f's="{DATE_STYLE}"', xml=f"<v>{days}</v>")

    with pytest.raises(CleanError) as raised:
        _cells(form=WorkbookFormat.XLSX, cells={"A1": "Date", "B2": cell})

    assert (
        f"sheet {SHEET} does not read, as fastexcel panics on it, as on a date too"
        " far before 1900 to hold: TimeDelta::milliseconds out of bounds"
    ) in str(raised.value)


def _xls_dated(*, when: date, days: float) -> SheetCells:
    # An XLS sheet whose date B2 is given another number of days, as a
    # crafted file may hold it, its style still a date's
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Date", "B2": when})])
    written = struct.pack("<d", days_since_epoch(value=when))
    assert data.count(written) == 1
    changed = data.replace(written, struct.pack("<d", days))
    return sheet_cells(workbook=open_workbook(data=changed), sheet=SHEET)


@pytest.mark.parametrize("when", [MIDNIGHT.date(), AFTERNOON], ids=["date", "time"])
@pytest.mark.parametrize("days", [1e8, 1e9, 1e20, 1e308, -1e8, -1e9, -1e11], ids=str)
def test_an_xls_date_too_far_from_1900_to_be_written_fails_the_build(
    when: date, days: float
) -> None:
    # As an XLSX date does, calamine reading a number styled as a date alike
    with pytest.raises(CleanError) as raised:
        _xls_dated(when=when, days=days)

    assert f"B2 of sheet {SHEET} holds a date too far from 1900 to be written" in (
        str(raised.value)
    )


@pytest.mark.parametrize("days", [-1e12, -1e308], ids=str)
def test_an_xls_date_too_far_before_1900_to_hold_fails_the_build(days: float) -> None:
    with pytest.raises(CleanError) as raised:
        _xls_dated(when=MIDNIGHT.date(), days=days)

    assert (
        f"sheet {SHEET} does not read, as fastexcel panics on it, as on a date too"
        " far before 1900 to hold: TimeDelta::milliseconds out of bounds"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("cell", "why"),
    [
        (Crafted(attributes='t="b"', xml="<v>2</v>"), "boolean cell value: 2"),
        (Crafted(attributes='t="n"', xml="<v>many</v>"), "Parse float error"),
        (
            Crafted(attributes='t="s"', xml="<v>99</v>"),
            "string index not found in shared strings table",
        ),
    ],
    ids=["a flag of 2", "a number of text", "a text past the shared strings"],
)
def test_an_xlsx_cell_calamine_cannot_read_fails_the_build(
    cell: Crafted, why: str
) -> None:
    # calamine refuses the sheet, in its own words, not saying which cell
    with pytest.raises(CleanError) as raised:
        _cells(form=WorkbookFormat.XLSX, cells={"A1": "Rate", "B2": cell})

    assert f"sheet {SHEET} does not read: calamine error: " in str(raised.value)
    assert why in str(raised.value)


def test_an_interruption_while_a_sheet_is_read_is_no_failure_of_the_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Only a panic, of the BaseExceptions, fails the build: the rest end the
    # run, as they would anywhere else
    def interrupted(*_: object, **__: object) -> NoReturn:
        raise KeyboardInterrupt

    monkeypatch.setattr(fastexcel.ExcelReader, "load_sheet", interrupted)

    with pytest.raises(KeyboardInterrupt):
        _cells(form=WorkbookFormat.XLSX, cells={"A1": "Rate"})


@given(value=st.floats(allow_nan=False, allow_infinity=False))
def test_a_number_is_written_as_the_shortest_text_that_reads_back(
    value: float,
) -> None:
    text = number_text(value=value)

    assert float(text) == value
    assert math.copysign(1, float(text)) == math.copysign(1, value)
    assert "e" not in text
    assert not text.endswith(".0")


@given(value=st.integers(min_value=-(2**53), max_value=2**53))
def test_a_whole_number_is_written_as_an_integer(value: int) -> None:
    assert number_text(value=float(value)) == str(value)
