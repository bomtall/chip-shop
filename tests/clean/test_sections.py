from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sections import scan_sections
from fryer.clean.table import clean_table
from fryer.core.declaration import Column, DType, Table
from fryer.core.sections import Sections

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

SECTIONS = Sections(
    labels=("Trusts", "Others"),
    totals=("TOTAL",),
    period_totals=("Quarter",),
    percentages=("percentage",),
    marks=(),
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


def _written(*, lines: list[str], tmp_path: Path) -> Path:
    path = tmp_path / "file.csv"
    path.write_text("\r\n".join(lines) + "\r\n", encoding="utf-8")
    return path


def _read(*, lines: list[str], tmp_path: Path, sections: Sections) -> pl.LazyFrame:
    return scan_sections(
        path=_written(lines=lines, tmp_path=tmp_path), sections=sections, table=TABLE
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
    read = scan_sections(path=path, sections=MARKED, table=MARKED_TABLE)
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
