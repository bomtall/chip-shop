import csv
from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sections import scan_sections
from fryer.clean.table import clean_table
from fryer.core.declaration import Column, DType, Table
from fryer.core.months import MONTH_NAMES
from fryer.core.publications import publication_of
from fryer.core.sections import Block, Sections
from fryer.core.sheet_layout import Cell
from fryer.core.workbook import WorkbookFormat
from tests.core.workbooks import FORMATS, Sheet, cells_of, workbook

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

SECTIONS = Sections(
    labels=("Trusts", "Others"),
    totals=("TOTAL",),
    period_totals=("Quarter",),
    percentages=("percentage",),
    marks=(),
    sheet=None,
    periods_below=False,
    ids_beside_periods=False,
    months_without_year=False,
    untotalled=(),
    after=(),
    beside=None,
)
TABLE = Table(
    primary_key=("code", "month"),
    header_row=True,
    columns={
        "kind": Column(dtype=DType.STR, source_name="section"),
        "code": Column(dtype=DType.STR, source_name="Code"),
        "name": Column(dtype=DType.STR, source_name="Name"),
        "month": Column(dtype=DType.DATE, source_name="period", time_format="%B %Y"),
        "assessed": Column(dtype=DType.I64, source_name="Assessed", nulls=("No Data",)),
        "admitted": Column(dtype=DType.I64, source_name="Admitted", nulls=("No Data",)),
        "percentage": Column(
            dtype=DType.F64,
            source_name="% assessed",
            also_named=("Percentage assessed",),
            nulls=("No Data",),
            digits=15,
        ),
    },
)
# Laid out as NHS England's files of VTE risk assessment to 2019-20 are: a
# title, England's figures under the periods, then each section, led by its
# label and periods, a group a month and one for the quarter, then its
# column names and rows, and its total, with a field more at each row's end
TITLE = "FIXTURE risk assessment April to May 2026,,,,,,,,,,,"
PERIODS = ",, April 2026 ,,, May 2026 ,,, Quarter 1 2026-27 ,,,"
MEASURES = ",," + " Assessed , Admitted , % assessed ," * 3
ENGLAND = (
    'England,,"1,300","1,350",96.30%,"1,310","1,360",96.32%,"2,610","2,710",96.31%,'
)
TRUSTS = "Trusts" + PERIODS
NAMES = " Code , Name " + ", Assessed , Admitted , % assessed " * 3 + ","
NORTH = (
    ' 0A1 , FIXTURE NORTH ,"1,200","1,250",96.00%,"1,210","1,260",96.03%,'
    '"2,410","2,510",96.02%,'
)
VALLEY = " 0C3 , FIXTURE VALLEY ,No Data,No Data,No Data,90,90,100.00%,90,90,100.00%,"
TRUSTS_TOTAL = (
    'TOTAL,,"1,200","1,250",96.00%,"1,300","1,350",96.30%,"2,500","2,600",96.15%,'
)
OTHERS = "Others" + PERIODS
OTHER_NAMES = " Code , Name " + ", Assessed , Admitted , Percentage assessed " * 3 + ","
SOUTH = ' 0D4 ,"FIXTURE SOUTH, COAST",100,100,100.00%,10,10,100.00%,110,110,100.00%,'
OTHERS_TOTAL = "TOTAL,,100,100,100.00%,10,10,100.00%,110,110,100.00%,"
BLANK = ",,,,,,,,,,,"
LINES = [
    TITLE,
    BLANK,
    PERIODS,
    MEASURES,
    ENGLAND,
    BLANK,
    TRUSTS,
    NAMES,
    NORTH,
    VALLEY,
    TRUSTS_TOTAL,
    BLANK,
    OTHERS,
    OTHER_NAMES,
    SOUTH,
    OTHERS_TOTAL,
    BLANK,
]
APRIL, MAY = date(2026, 4, 1), date(2026, 5, 1)
# The key's quarter, whose months the files name
PUBLICATION = publication_of(key="2026-Q2")


def _written(*, lines: list[str], tmp_path: Path) -> Path:
    path = tmp_path / "file.csv"
    path.write_text("\r\n".join(lines) + "\r\n", encoding="utf-8")
    return path


def _read(*, lines: list[str], tmp_path: Path, sections: Sections) -> pl.LazyFrame:
    return scan_sections(
        path=_written(lines=lines, tmp_path=tmp_path),
        sections=sections,
        table=TABLE,
        publication=PUBLICATION,
    )


def _built(*, lines: list[str], tmp_path: Path) -> pl.DataFrame:
    read = _read(lines=lines, tmp_path=tmp_path, sections=SECTIONS)
    return clean_table(table=TABLE, raw=read, key="all").collect()


def _refusal(*, lines: list[str], tmp_path: Path) -> str:
    with pytest.raises(CleanError) as raised:
        _built(lines=lines, tmp_path=tmp_path)
    return str(raised.value)


def _replaced(*, line: str, by: str) -> list[str]:
    return [by if each == line else each for each in LINES]


def test_each_row_of_a_section_is_read_once_for_each_period(tmp_path: Path) -> None:
    built = _built(lines=LINES, tmp_path=tmp_path)

    assert built.rows() == [
        ("Trusts", "0A1", "FIXTURE NORTH", APRIL, 1200, 1250, 96.0),
        ("Trusts", "0A1", "FIXTURE NORTH", MAY, 1210, 1260, 96.03),
        ("Trusts", "0C3", "FIXTURE VALLEY", APRIL, None, None, None),
        ("Trusts", "0C3", "FIXTURE VALLEY", MAY, 90, 90, 100.0),
        ("Others", "0D4", "FIXTURE SOUTH, COAST", APRIL, 100, 100, 100.0),
        ("Others", "0D4", "FIXTURE SOUTH, COAST", MAY, 10, 10, 100.0),
    ]


def test_each_column_is_read_by_the_name_the_table_declares(tmp_path: Path) -> None:
    # Whichever of its names a section gives it, and the figures as text,
    # less their commas and percent signs, for clean_table to cast
    read = _read(lines=LINES, tmp_path=tmp_path, sections=SECTIONS).collect()

    assert read.columns == [
        "section",
        "Code",
        "Name",
        "period",
        "Assessed",
        "Admitted",
        "% assessed",
    ]
    assert read.row(0) == (
        "Trusts",
        " 0A1 ",
        " FIXTURE NORTH ",
        "April 2026",
        "1200",
        "1250",
        "96.00",
    )


def test_every_group_is_read_where_no_period_totals_others(tmp_path: Path) -> None:
    sections = Sections(
        labels=SECTIONS.labels,
        totals=SECTIONS.totals,
        period_totals=(),
        percentages=(),
        marks=(),
        sheet=None,
        periods_below=False,
        ids_beside_periods=False,
        months_without_year=False,
        untotalled=(),
        after=(),
        beside=None,
    )

    read = _read(lines=LINES, tmp_path=tmp_path, sections=sections).collect()

    assert read["period"].unique(maintain_order=True).to_list() == [
        "April 2026",
        "May 2026",
        "Quarter 1 2026-27",
    ]
    assert read["% assessed"][0] == "96.00%"


def test_a_section_of_one_period_is_read_as_wide_as_its_header(tmp_path: Path) -> None:
    lines = [
        "Trusts,, April 2026 ,,,",
        " Code , Name , Assessed , Admitted , % assessed ,",
        " 0A1 , FIXTURE NORTH ,12,13,92.31%,",
        "TOTAL,,12,13,92.31%,",
        "Others,, April 2026 ,,,",
        " Code , Name , Assessed , Admitted , % assessed ,",
        " 0D4 , FIXTURE SOUTH ,1,1,100.00%,",
        "TOTAL,,1,1,100.00%,",
    ]

    built = _built(lines=lines, tmp_path=tmp_path)

    assert built.select("code", "assessed").rows() == [("0A1", 12), ("0D4", 1)]


def test_a_sections_total_is_found_in_whichever_id_field_holds_it(
    tmp_path: Path,
) -> None:
    # As 2014-15's files write it in the field of the name, and either way
    sections = Sections(
        labels=SECTIONS.labels,
        totals=("TOTAL", "Total"),
        period_totals=SECTIONS.period_totals,
        percentages=SECTIONS.percentages,
        marks=(),
        sheet=None,
        periods_below=False,
        ids_beside_periods=False,
        months_without_year=False,
        untotalled=(),
        after=(),
        beside=None,
    )
    lines = _replaced(
        line=TRUSTS_TOTAL, by=TRUSTS_TOTAL.replace("TOTAL,,", ", Total ,")
    )
    read = _read(lines=lines, tmp_path=tmp_path, sections=sections)

    built = clean_table(table=TABLE, raw=read, key="all").collect()

    assert built.equals(_built(lines=LINES, tmp_path=tmp_path))


def test_a_figure_padded_with_spaces_is_read_as_its_number(tmp_path: Path) -> None:
    lines = _replaced(
        line=NORTH, by=NORTH.replace('"1,200","1,250"', '" 1,200 ",1250 ')
    )

    built = _built(lines=lines, tmp_path=tmp_path)

    assert built.equals(_built(lines=LINES, tmp_path=tmp_path))


# A file whose providers' months may be marked in place of their figures, as
# 2014-15's are, and a table that keeps each month's mark
MARKED = Sections(
    labels=SECTIONS.labels,
    totals=SECTIONS.totals,
    period_totals=SECTIONS.period_totals,
    percentages=SECTIONS.percentages,
    marks=("-", "Nil return", "No Data"),
    sheet=None,
    periods_below=False,
    ids_beside_periods=False,
    months_without_year=False,
    untotalled=(),
    after=(),
    beside=None,
)
MARKED_TABLE = Table(
    primary_key=TABLE.primary_key,
    header_row=True,
    columns={
        **{
            name: Column(
                dtype=column.dtype,
                source_name=column.source_name,
                also_named=column.also_named,
                time_format=column.time_format,
                digits=column.digits,
            )
            for name, column in TABLE.columns.items()
        },
        "marked": Column(dtype=DType.STR, source_name="mark"),
    },
)
MARKED_VALLEY = (
    " 0C3 , FIXTURE VALLEY , - , - ,-,Nil return , Nil return,Nil return,,,,"
)


def _marked(*, lines: list[str], tmp_path: Path) -> pl.DataFrame:
    path = _written(lines=lines, tmp_path=tmp_path)
    read = scan_sections(
        path=path, sections=MARKED, table=MARKED_TABLE, publication=PUBLICATION
    )
    return clean_table(table=MARKED_TABLE, raw=read, key="all").collect()


def test_a_month_marked_in_place_of_its_figures_keeps_its_mark(
    tmp_path: Path,
) -> None:
    # Its figures null and its mark beside them, trimmed as any field the
    # params name is read; a month of figures marks nothing, and No Data is a
    # mark as any other, not a null
    lines = _replaced(line=VALLEY, by=MARKED_VALLEY)

    built = _marked(lines=lines, tmp_path=tmp_path)

    assert built.columns[-1] == "marked"
    assert built.select("code", "month", "assessed", "marked").rows() == [
        ("0A1", APRIL, 1200, None),
        ("0A1", MAY, 1210, None),
        ("0C3", APRIL, None, "-"),
        ("0C3", MAY, None, "Nil return"),
        ("0D4", APRIL, 100, None),
        ("0D4", MAY, 10, None),
    ]
    assert set(_marked(lines=LINES, tmp_path=tmp_path)["marked"]) == {"No Data", None}


@pytest.mark.parametrize(
    ("valley", "expected"),
    [
        (
            " 0C3 , FIXTURE VALLEY , - ,90,100.00%,90,90,100.00%,,,,",
            (
                "row 10 of the file gives -, 90, 100.00% under April 2026, neither"
                " its figures nor one of params.marks, -; Nil return; No Data, in"
                " each field in place of them"
            ),
        ),
        (
            " 0C3 , FIXTURE VALLEY , - ,Nil return, - ,90,90,100.00%,,,,",
            "row 10 of the file gives -, Nil return, - under April 2026",
        ),
        (
            " 0C3 , FIXTURE VALLEY , - , - ,,90,90,100.00%,,,,",
            "row 10 of the file gives -, -, a blank field under April 2026",
        ),
        (
            " 0C3 , FIXTURE VALLEY ,,,,90,90,100.00%,,,,",
            (
                "row 10 of the file gives a blank field, a blank field, a blank"
                " field under April 2026, neither its figures nor one of"
                " params.marks"
            ),
        ),
        (
            " 0C3 , FIXTURE VALLEY ,88,,97.00%,90,90,100.00%,,,,",
            "row 10 of the file gives 88, a blank field, 97.00% under April 2026",
        ),
    ],
    ids=[
        "beside a figure",
        "beside another mark",
        "beside a blank field",
        "a month left blank",
        "a count left blank beside figures",
    ],
)
def test_a_month_neither_given_nor_marked_whole_is_refused(
    tmp_path: Path, valley: str, expected: str
) -> None:
    lines = _replaced(line=VALLEY, by=valley)

    with pytest.raises(CleanError) as raised:
        _marked(lines=lines, tmp_path=tmp_path)

    assert expected in str(raised.value)


@pytest.mark.parametrize(
    ("lines", "expected"),
    [
        (
            [each.replace("Others", "Other providers") for each in LINES],
            "the file has no section led by Others",
        ),
        (
            [*LINES, *LINES[6:11]],
            "the file has more than one section led by Trusts",
        ),
        (
            [*LINES[:10], *LINES[12:]],
            (
                "section Trusts has no row of its total, TOTAL, before row 11 of"
                " the file"
            ),
        ),
        (
            LINES[:15],
            "section Others has no row of its total, TOTAL, before row 16",
        ),
        (
            [*LINES[:9], BLANK, *LINES[9:]],
            (
                "row 10 of the file is blank, among the rows of section Trusts"
                " before its total, TOTAL"
            ),
        ),
        (
            [*LINES, "Community trusts" + PERIODS],
            (
                "row 18 of the file is in no section, after a section's total, and"
                " is not blank"
            ),
        ),
        (
            [*LINES[:12], "Others,,,,,,,,,,,", *LINES[13:]],
            (
                "section Others names no period over its columns, or no column, in"
                " the two rows it leads with"
            ),
        ),
        (
            _replaced(line=OTHERS, by="Others,, April 2026 ,, May 2026 ,,,,,,,"),
            (
                "the periods of section Others, April 2026, May 2026, do not each"
                " head as many of its 9 columns after its first 2"
            ),
        ),
        (
            _replaced(line=NAMES, by=NAMES.replace(" Name ", "", 1)),
            "section Trusts names no column 2 of its header",
        ),
        (
            _replaced(line=NAMES, by=NAMES.replace(" Admitted ", " Total ", 1)),
            (
                "section Trusts names the columns under May 2026 otherwise than"
                " those under April 2026: Assessed, Admitted, % assessed"
            ),
        ),
        (
            _replaced(line=NAMES, by=NAMES.replace(" Name ", " Code ", 1)),
            (
                "section Trusts names more than one column Code, or one a name the"
                " reader adds, section, period"
            ),
        ),
        (
            _replaced(line=OTHER_NAMES, by=OTHER_NAMES.replace(" Name ", " period ")),
            "section Others names more than one column period",
        ),
        (
            _replaced(line=NORTH, by=NORTH + "1"),
            (
                "row 9 of the file has a field past column 11, the last of section"
                " Trusts"
            ),
        ),
        (
            _replaced(line=TRUSTS_TOTAL, by=TRUSTS_TOTAL + "1"),
            (
                "row 11 of the file has a field past column 11, the last of section"
                " Trusts"
            ),
        ),
        (
            _replaced(line=SOUTH, by=SOUTH.replace("100.00%,10,", "100.00,10,")),
            (
                "column % assessed has 100.00 in period April 2026, not written as a"
                " percentage, with % after its number, as params.percentages says"
            ),
        ),
        (
            _replaced(line=SOUTH, by=SOUTH.replace(",100,100,", ',"1,00",100,', 1)),
            (
                "column Assessed has 1,00 in period April 2026: its commas do not"
                " each part the thousands"
            ),
        ),
        (
            _replaced(line=NAMES, by=NAMES.replace(" Name ", " Title ", 1)),
            (
                "section Others gives the columns section, Code, Name, period,"
                " Assessed, Admitted, % assessed, not those section Trusts gives,"
                " section, Code, Title, period"
            ),
        ),
        (
            [
                *LINES[:6],
                "Community trusts" + PERIODS,
                NAMES,
                NORTH.replace("0A1", "0Z9"),
                TRUSTS_TOTAL,
                BLANK,
                *LINES[6:],
            ],
            (
                "row 10 of the file is a total, TOTAL, before the first section,"
                " Trusts, so of a section no declared label leads"
            ),
        ),
        (
            [*LINES[:4], ",TOTAL,1,1,100.00%,1,1,100.00%,2,2,100.00%,", *LINES[5:]],
            "row 5 of the file is a total, TOTAL, before the first section",
        ),
        (
            [
                "Trusts,, April 2026 ,,",
                " Code , Assessed , Assessed ,,",
                " 0A1 ,12,13,,",
                "TOTAL,,12,,",
                "Others,, April 2026 ,,",
                " Code , Name , Assessed ,,",
                " 0D4 , FIXTURE SOUTH ,1,,",
                "TOTAL,,1,,",
            ],
            (
                "section Trusts names more than one column Assessed, or one a name"
                " the reader adds, section, period"
            ),
        ),
    ],
    ids=[
        "a section named otherwise",
        "a section twice",
        "a section without its total",
        "the last section without its total",
        "a blank row among a section's rows",
        "a table after the last section",
        "a section heading no period",
        "periods over groups of other widths",
        "a column with no name",
        "a group named otherwise",
        "a column named twice",
        "a column of a name the reader adds",
        "a figure past the last column",
        "a field past the last column of a total",
        "a percentage without its sign",
        "a comma that parts no thousands",
        "a column one section names otherwise",
        "a section before the first",
        "a total in the name's field before the first section",
        "an id column named as a figure",
    ],
)
def test_a_file_not_laid_out_in_its_sections_is_refused(
    tmp_path: Path, lines: list[str], expected: str
) -> None:
    assert expected in _refusal(lines=lines, tmp_path=tmp_path)


def test_a_file_that_ends_before_a_sections_names_is_refused(tmp_path: Path) -> None:
    # Rather than reading past its last row
    lines = [*LINES[:12], OTHERS]

    assert (
        "section Others has no row naming its columns before the file's end, at row 13"
    ) in _refusal(lines=lines, tmp_path=tmp_path)


def test_a_column_of_percentages_a_section_lacks_is_left_for_the_cleaning(
    tmp_path: Path,
) -> None:
    lines = [
        each.replace(" % assessed ", " Done ").replace(
            " Percentage assessed ", " Done "
        )
        for each in LINES
    ]

    assert "% assessed not in the table" in _refusal(lines=lines, tmp_path=tmp_path)


def _on_a_sheet(
    *,
    rows: list[list[str | float | None]],
    merged: tuple[str, ...],
    form: WorkbookFormat,
    tmp_path: Path,
) -> Path:
    path = tmp_path / f"file.{form}"
    sheets = [
        Sheet(name="Notes", cells={"A1": "FIXTURE"}),
        Sheet(name="Figures", cells=cells_of(rows=rows), merged=merged),
    ]
    path.write_bytes(workbook(form=form, sheets=sheets))
    return path


# The sections of the file of text on a sheet of their own, each field a cell
ON_A_SHEET = Sections(
    labels=SECTIONS.labels,
    totals=SECTIONS.totals,
    period_totals=SECTIONS.period_totals,
    percentages=SECTIONS.percentages,
    marks=(),
    sheet="Figures",
    periods_below=False,
    ids_beside_periods=False,
    months_without_year=False,
    untotalled=(),
    after=(),
    beside=None,
)


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheets_sections_are_read_as_a_files_are(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    rows: list[list[str | float | None]] = [
        [field or None for field in next(csv.reader([line]))] for line in LINES
    ]
    path = _on_a_sheet(rows=rows, merged=(), form=form, tmp_path=tmp_path)

    read = scan_sections(
        path=path, sections=ON_A_SHEET, table=TABLE, publication=PUBLICATION
    )

    built = clean_table(table=TABLE, raw=read, key="all").collect()
    assert built.equals(_built(lines=LINES, tmp_path=tmp_path))


def test_a_workbook_without_the_sheet_of_its_sections_is_refused(
    tmp_path: Path,
) -> None:
    path = tmp_path / "file.xlsx"
    path.write_bytes(
        workbook(form=WorkbookFormat.XLSX, sheets=[Sheet(name="Notes", cells={})])
    )

    with pytest.raises(CleanError) as raised:
        scan_sections(
            path=path, sections=ON_A_SHEET, table=TABLE, publication=PUBLICATION
        )

    assert "the workbook has no sheet Figures, only Notes" in str(raised.value)


# Laid out as NHS England's workbook of VTE risk assessment of 2011-12's
# second quarter is: a title, then each section led by its label alone, its
# periods on the row below, each merged over its group, then its columns'
# names, its rows, a month marked merged over its group, and its total, but
# for the last, which gives none; England's row and a note below the last;
# and the areas' codes beside the first section's rows
WORKBOOK_TABLE = Table(
    primary_key=("code", "month"),
    header_row=True,
    columns={
        "kind": Column(dtype=DType.STR, source_name="section"),
        "area": Column(dtype=DType.STR, source_name="Area"),
        "area_code": Column(dtype=DType.STR, source_name="Area code"),
        "code": Column(dtype=DType.STR, source_name="Code"),
        "name": Column(dtype=DType.STR, source_name="Name"),
        "month": Column(dtype=DType.DATE, source_name="period", time_format="%B %Y"),
        "assessed": Column(dtype=DType.F64, source_name="Assessed", digits=15),
        "admitted": Column(dtype=DType.I64, source_name="Admitted"),
        "share": Column(dtype=DType.F64, source_name="Share", digits=15),
        "marked": Column(dtype=DType.STR, source_name="mark"),
    },
)
IN_A_WORKBOOK = Sections(
    labels=("Trusts", "Others"),
    totals=("Total",),
    period_totals=("Quarter",),
    percentages=(),
    marks=("*nil return",),
    sheet="Figures",
    periods_below=True,
    ids_beside_periods=False,
    months_without_year=False,
    untotalled=("Others",),
    after=("England",),
    beside=Block(first=Cell(row=6, column=20), last=Cell(row=7, column=21)),
)
GROUPS = ("E", "G"), ("H", "J"), ("K", "M")
WORKBOOK_PERIODS: list[str | float | None] = [
    None,
    None,
    None,
    None,
    "April 2026",
    None,
    None,
    "May 2026",
    None,
    None,
    "Quarter 1 2026-27",
]
WORKBOOK_NAMES: list[str | float | None] = [
    "Area",
    "Area code",
    "Code",
    "Name",
    *["Assessed", "Admitted", "Share"] * 3,
]
WORKBOOK_ROWS: list[list[str | float | None]] = [
    ["FIXTURE risk assessments, April to May 2026"],
    [],
    ["Trusts"],
    WORKBOOK_PERIODS,
    WORKBOOK_NAMES,
    [
        "Q1",
        "E1",
        "0A1",
        "FIXTURE NORTH",
        1200,
        1250,
        0.96,
        1210,
        1260,
        0.9603,
        2410,
        2510,
        0.9602,
        *[None] * 6,
        "Q1",
        "E1",
    ],
    [
        "Q2",
        "E2",
        "0C3",
        "FIXTURE VALLEY",
        "*nil return",
        None,
        None,
        4.5,
        5,
        0.9,
        4.5,
        5,
        0.9,
        *[None] * 6,
        "Q2",
        "E2",
    ],
    [
        "Total",
        None,
        None,
        None,
        1200,
        1250,
        0.96,
        1214.5,
        1265,
        0.96,
        2414.5,
        2515,
        0.96,
    ],
    [],
    ["Others"],
    WORKBOOK_PERIODS,
    WORKBOOK_NAMES,
    ["Q1", "E1", "0D4", "FIXTURE SOUTH", 100, 100, 1, 10, 10, 1, 110, 110, 1],
    [],
    ["England", None, None, None, 1300, 1350, 0.96, 1310, 1360, 0.96, 2610, 2710, 0.96],
    [],
    ["*A note on what *nil return means"],
]
# Each period merged over its group, the mark over its month's cells and each
# total's label over the id columns, as the real workbook merges them
WORKBOOK_MERGED = (
    *(f"{first}{row}:{last}{row}" for row in (4, 11) for first, last in GROUPS),
    "E7:G7",
    "A8:D8",
)


def _from_workbook(
    *,
    rows: list[list[str | float | None]],
    sections: Sections,
    form: WorkbookFormat,
    tmp_path: Path,
) -> pl.DataFrame:
    path = _on_a_sheet(rows=rows, merged=WORKBOOK_MERGED, form=form, tmp_path=tmp_path)
    read = scan_sections(
        path=path, sections=sections, table=WORKBOOK_TABLE, publication=PUBLICATION
    )
    return clean_table(table=WORKBOOK_TABLE, raw=read, key="all").collect()


def _workbook_refusal(
    *, rows: list[list[str | float | None]], sections: Sections, tmp_path: Path
) -> str:
    with pytest.raises(CleanError) as raised:
        _from_workbook(
            rows=rows, sections=sections, form=WorkbookFormat.XLS, tmp_path=tmp_path
        )
    return str(raised.value)


def _with_row(
    *, at: int, row: list[str | float | None]
) -> list[list[str | float | None]]:
    # The workbook's rows with the row of this number, from 1, replaced
    return [
        row if number == at else each for number, each in enumerate(WORKBOOK_ROWS, 1)
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_a_workbooks_sections_are_read_as_its_sheet_lays_them_out(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each section's periods below its label, the mark merged over a month's
    # cells kept, the section of no total read to its blank row, and England's
    # row, the note and the areas' codes beside the rows passed over
    built = _from_workbook(
        rows=WORKBOOK_ROWS, sections=IN_A_WORKBOOK, form=form, tmp_path=tmp_path
    )

    assert built.rows() == [
        ("Trusts", "Q1", "E1", "0A1", "FIXTURE NORTH", APRIL, 1200.0, 1250, 0.96, None),
        ("Trusts", "Q1", "E1", "0A1", "FIXTURE NORTH", MAY, 1210.0, 1260, 0.9603, None),
        (
            "Trusts",
            "Q2",
            "E2",
            "0C3",
            "FIXTURE VALLEY",
            APRIL,
            None,
            None,
            None,
            "*nil return",
        ),
        ("Trusts", "Q2", "E2", "0C3", "FIXTURE VALLEY", MAY, 4.5, 5, 0.9, None),
        ("Others", "Q1", "E1", "0D4", "FIXTURE SOUTH", APRIL, 100.0, 100, 1.0, None),
        ("Others", "Q1", "E1", "0D4", "FIXTURE SOUTH", MAY, 10.0, 10, 1.0, None),
    ]


def test_a_section_of_no_total_may_run_to_the_files_end(tmp_path: Path) -> None:
    sections = Sections(
        labels=IN_A_WORKBOOK.labels,
        totals=IN_A_WORKBOOK.totals,
        period_totals=IN_A_WORKBOOK.period_totals,
        percentages=(),
        marks=IN_A_WORKBOOK.marks,
        sheet="Figures",
        periods_below=True,
        ids_beside_periods=False,
        months_without_year=False,
        untotalled=("Others",),
        after=(),
        beside=IN_A_WORKBOOK.beside,
    )

    built = _from_workbook(
        rows=WORKBOOK_ROWS[:13],
        sections=sections,
        form=WorkbookFormat.XLS,
        tmp_path=tmp_path,
    )

    assert built["code"].to_list()[-2:] == ["0D4", "0D4"]


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        (
            _with_row(at=3, row=["Trusts", "FIXTURE"]),
            (
                "section Trusts gives more than its label on the row it leads with,"
                " row 3 of the file, or a field before its periods on the row below,"
                " where its periods are on a row of their own"
            ),
        ),
        (
            _with_row(at=11, row=["FIXTURE", *WORKBOOK_PERIODS[1:]]),
            "section Others gives more than its label on the row it leads with, row 10",
        ),
        (
            [
                *WORKBOOK_ROWS[:13],
                ["Total", None, None, None, 100, 100, 1],
                *WORKBOOK_ROWS[13:],
            ],
            (
                "row 14 of the file is a total, Total, among the rows of section"
                " Others, which params.untotalled_sections says gives none"
            ),
        ),
        (
            WORKBOOK_ROWS[:11],
            (
                "section Others has no row naming its columns before the file's"
                " end, at row 11"
            ),
        ),
        (
            _with_row(at=15, row=["All of England", None, None, None, 1300]),
            (
                "the row after the last section is not led by England, as"
                " params.after_sections says, but row 15 is next"
            ),
        ),
        (
            WORKBOOK_ROWS[:14],
            (
                "the row after the last section is not led by England, as"
                " params.after_sections says, but the file's end is next"
            ),
        ),
        (
            _with_row(at=17, row=["*A note", "FIXTURE"]),
            (
                "row 17 of the file is after the row of England, below the last"
                " section, and is no note, one field alone, the first"
            ),
        ),
        (
            _with_row(at=17, row=[None, "*A note"]),
            "row 17 of the file is after the row of England, below the last section",
        ),
        (
            _with_row(at=7, row=[*WORKBOOK_ROWS[6][:20], "E9"]),
            (
                "Q2, E9, in T6:U7, the cells params.beside_sections says are beside"
                " the sections, is given by no section's row among its id fields,"
                " so would be lost"
            ),
        ),
        (
            [row[:13] for row in WORKBOOK_ROWS],
            (
                "the file holds nothing in T6:U7, the cells params.beside_sections"
                " says are beside its sections, which may have moved"
            ),
        ),
        (
            _with_row(at=7, row=[*WORKBOOK_ROWS[6][:5], 5, *WORKBOOK_ROWS[6][6:]]),
            (
                "row 7 of the file gives *nil return, 5, a blank field under April"
                " 2026, neither its figures nor one of params.marks, *nil return, in"
                " each field, or in the first alone, merged, in place of them"
            ),
        ),
    ],
    ids=[
        "a label not alone on its row",
        "a field before the periods",
        "a total in a section of none",
        "a file ending before a section's names",
        "england's row renamed",
        "no row after the last section",
        "a note of two fields",
        "a note not in the first field",
        "an area's code no row gives",
        "the block beside moved",
        "a mark beside a figure",
    ],
)
def test_a_workbook_not_laid_out_as_its_sections_say_is_refused(
    tmp_path: Path, rows: list[list[str | float | None]], expected: str
) -> None:
    assert expected in _workbook_refusal(
        rows=rows, sections=IN_A_WORKBOOK, tmp_path=tmp_path
    )


def test_a_mark_in_a_groups_first_field_alone_is_refused_in_a_file_of_text(
    tmp_path: Path,
) -> None:
    # As a file of text merges no cells, a mark is given in each field
    lines = _replaced(line=VALLEY, by=" 0C3 , FIXTURE VALLEY , - ,,,90,90,100.00%,,,,")

    with pytest.raises(CleanError) as raised:
        _marked(lines=lines, tmp_path=tmp_path)

    assert "in each field in place of them" in str(raised.value)


# Laid out as NHS England's workbooks of VTE risk assessment of 2010-11 are:
# a title, then each section led by its label alone, then a row naming its
# id columns, each merged over that row and the next, and its periods, each
# naming its month alone, then a row naming each group's columns alone, its
# rows and its total
BESIDE_TABLE = Table(
    primary_key=("code", "month"),
    header_row=True,
    columns={
        "kind": Column(dtype=DType.STR, source_name="section"),
        "code": Column(dtype=DType.STR, source_name="Code"),
        "name": Column(dtype=DType.STR, source_name="Name"),
        "month": Column(dtype=DType.DATE, source_name="period", time_format="%B %Y"),
        "assessed": Column(dtype=DType.I64, source_name="Assessed"),
        "admitted": Column(dtype=DType.I64, source_name="Admitted"),
        "share": Column(dtype=DType.F64, source_name="Share", digits=15),
    },
)
BESIDE_PERIODS = Sections(
    labels=("Trusts", "Others"),
    totals=("Total",),
    period_totals=("Quarter",),
    percentages=(),
    marks=(),
    sheet="Figures",
    periods_below=True,
    ids_beside_periods=True,
    months_without_year=True,
    untotalled=(),
    after=(),
    beside=None,
)
BESIDE_NAMES: list[str | float | None] = [
    None,
    None,
    *["Assessed", "Admitted", "Share"] * 3,
]


def _beside_rows(*, first: str, second: str) -> list[list[str | float | None]]:
    # The workbook's rows, its sections' months named as given
    periods: list[str | float | None] = [
        "Code",
        "Name",
        first,
        None,
        None,
        second,
        None,
        None,
        "Quarter 1",
    ]
    return [
        ["FIXTURE risk assessments"],
        [],
        ["Trusts"],
        periods,
        BESIDE_NAMES,
        [
            "0A1",
            "FIXTURE NORTH",
            1200,
            1250,
            0.96,
            1210,
            1260,
            0.9603,
            2410,
            2510,
            0.96,
        ],
        ["Total", None, 1200, 1250, 0.96, 1210, 1260, 0.9603, 2410, 2510, 0.96],
        [],
        ["Others"],
        periods,
        BESIDE_NAMES,
        ["0D4", "FIXTURE SOUTH", 100, 100, 1, 10, 10, 1, 110, 110, 1],
        ["Total", None, 100, 100, 1, 10, 10, 1, 110, 110, 1],
    ]


# Each id column's name merged over its row and the next, and each period
# over its group, as the real workbooks merge them
BESIDE_MERGED = tuple(
    merge
    for row in (4, 10)
    for merge in (
        f"A{row}:A{row + 1}",
        f"B{row}:B{row + 1}",
        f"C{row}:E{row}",
        f"F{row}:H{row}",
        f"I{row}:K{row}",
    )
)


def _beside(
    *,
    rows: list[list[str | float | None]],
    key: str,
    form: WorkbookFormat,
    tmp_path: Path,
) -> pl.DataFrame:
    path = _on_a_sheet(rows=rows, merged=BESIDE_MERGED, form=form, tmp_path=tmp_path)
    read = scan_sections(
        path=path,
        sections=BESIDE_PERIODS,
        table=BESIDE_TABLE,
        publication=publication_of(key=key),
    )
    return clean_table(table=BESIDE_TABLE, raw=read, key=key).collect()


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("key", "months"),
    [
        ("2026-Q2", (APRIL, MAY)),
        ("2027-Q1", (date(2027, 1, 1), date(2027, 2, 1))),
    ],
    ids=["a quarter of one year", "the next year's first quarter"],
)
def test_months_named_alone_beside_the_id_columns_are_of_the_keys_quarter(
    tmp_path: Path, form: WorkbookFormat, key: str, months: tuple[date, date]
) -> None:
    # Each id column read by its name on the row of the periods, and each
    # month, named alone, in the year it is of in the key's quarter
    earlier, later = months
    rows = _beside_rows(
        first=MONTH_NAMES[earlier.month - 1], second=MONTH_NAMES[later.month - 1]
    )

    built = _beside(rows=rows, key=key, form=form, tmp_path=tmp_path)

    assert built.rows() == [
        ("Trusts", "0A1", "FIXTURE NORTH", earlier, 1200, 1250, 0.96),
        ("Trusts", "0A1", "FIXTURE NORTH", later, 1210, 1260, 0.9603),
        ("Others", "0D4", "FIXTURE SOUTH", earlier, 100, 100, 1.0),
        ("Others", "0D4", "FIXTURE SOUTH", later, 10, 10, 1.0),
    ]


def _beside_with(
    *, rows: list[list[str | float | None]], at: int, row: list[str | float | None]
) -> list[list[str | float | None]]:
    # The rows with the row of this number, from 1, replaced
    return [row if number == at else each for number, each in enumerate(rows, 1)]


BESIDE_ROWS = _beside_rows(first="April", second="May")
NOT_BESIDE = (
    "section Trusts does not name its id columns on the row of its periods, row 4"
    " of the file, before them, each above a blank field, as"
    " params.ids_beside_periods says"
)


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        (
            _beside_rows(first="July", second="May"),
            (
                "section Trusts heads a group of its columns July, not a month of its"
                " key's period named alone, April, May, June, as"
                " params.months_without_year says each is"
            ),
        ),
        (
            _beside_rows(first="April 2026", second="May"),
            "section Trusts heads a group of its columns April 2026, not a month",
        ),
        (
            _beside_with(
                rows=_beside_with(
                    rows=BESIDE_ROWS, at=4, row=[None, None, *BESIDE_ROWS[3][2:]]
                ),
                at=5,
                row=["Code", "Name", *BESIDE_NAMES[2:]],
            ),
            NOT_BESIDE,
        ),
        (
            _beside_with(
                rows=BESIDE_ROWS, at=4, row=["Code", None, *BESIDE_ROWS[3][2:]]
            ),
            NOT_BESIDE,
        ),
        (_beside_with(rows=BESIDE_ROWS, at=5, row=[]), NOT_BESIDE),
    ],
    ids=[
        "a month of another quarter",
        "a month named with its year",
        "the id columns named below the periods",
        "an id column unnamed beside the periods",
        "no column named below the periods",
    ],
)
def test_a_workbook_not_laid_out_as_2010_11s_are_is_refused(
    tmp_path: Path, rows: list[list[str | float | None]], expected: str
) -> None:
    with pytest.raises(CleanError) as raised:
        _beside(rows=rows, key="2026-Q2", form=WorkbookFormat.XLS, tmp_path=tmp_path)

    assert expected in str(raised.value)
