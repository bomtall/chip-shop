from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.sections import Block, Sections, sections_of, sheet_of
from fryer.core.sheet_layout import Cell, LayoutError

if TYPE_CHECKING:
    from collections.abc import Mapping

FETCH = {
    "fetch": "http_publications",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
# The params of a file in sections, as a file of NHS trusts and independent
# providers gives them
SECTIONED = {
    "sections": "Acute Trusts; Independent Providers",
    "section_total": "TOTAL",
}


def _source(*, params: Mapping[str, str | float | bool]) -> Source:
    return Source.model_validate({**FETCH, "params": params})


def _refusal(*, params: Mapping[str, str | float | bool]) -> str:
    with pytest.raises(LayoutError) as raised:
        sections_of(source=_source(params=params))
    return str(raised.value)


def test_a_source_without_sections_reads_its_file_as_before() -> None:
    assert sections_of(source=_source(params={"media_type": "text/csv"})) is None


def test_a_file_in_sections_is_read_as_its_params_say() -> None:
    params = {
        **SECTIONED,
        "section_total": "TOTAL; Total",
        "period_totals": "Quarter; Year",
        "percentages": "assessed_percentage",
        "marks": "-; Nil return",
    }

    assert sections_of(source=_source(params=params)) == Sections(
        labels=("Acute Trusts", "Independent Providers"),
        totals=("TOTAL", "Total"),
        period_totals=("Quarter", "Year"),
        percentages=("assessed_percentage",),
        marks=("-", "Nil return"),
        sheet=None,
        periods_below=False,
        ids_beside_periods=False,
        months_without_year=False,
        untotalled=(),
        after=(),
        beside=None,
    )


def test_a_workbooks_sections_are_read_as_their_params_say() -> None:
    # As NHS England's VTE risk assessment of 2011-12's second quarter lays
    # out its sheet
    params = {
        "sections": "NHS acute providers(1); PCT Providers(1); IS Providers(1)",
        "section_total": "Total",
        "sheet": "Q2 2011-12 VTE Risk Assessments",
        "periods_below": True,
        "untotalled_sections": "PCT Providers(1)",
        "after_sections": "All providers of NHS funded acute care",
        "beside_sections": "AA7:AB16",
    }

    sections = sections_of(source=_source(params=params))

    assert sections is not None
    assert sections.sheet == "Q2 2011-12 VTE Risk Assessments"
    assert sections.periods_below
    assert sections.untotalled == ("PCT Providers(1)",)
    assert sections.after == ("All providers of NHS funded acute care",)
    assert sections.beside == Block(
        first=Cell(row=7, column=27), last=Cell(row=16, column=28)
    )
    assert sections.beside.reference() == "AA7:AB16"


def test_a_workbook_of_2010_11s_layout_is_read_as_its_params_say() -> None:
    # As NHS England's VTE risk assessment of 2010-11 lays out its sheets: its
    # id columns named beside its periods, each month named alone, on a sheet
    # named by each quarter
    params = {
        "sections": "NHS acute providers(1); PCT Providers(1); IS Providers(1)",
        "section_total": "Total",
        "sheet": "Q{financial_quarter} {financial_year} VTE risk assessments",
        "periods_below": True,
        "ids_beside_periods": True,
        "months_without_year": True,
    }

    sections = sections_of(source=_source(params=params))

    assert sections is not None
    assert (sections.ids_beside_periods, sections.months_without_year) == (
        True,
        True,
    )
    assert sheet_of(sections=sections, first_day=date(2010, 7, 1)) == (
        "Q2 2010-11 VTE risk assessments"
    )
    assert sheet_of(sections=sections, first_day=date(2011, 1, 1)) == (
        "Q4 2010-11 VTE risk assessments"
    )


def test_a_sheet_named_without_codes_is_the_same_sheet_for_every_key() -> None:
    params = {**SECTIONED, "sheet": "Q2 2011-12 VTE Risk Assessments"}
    sections = sections_of(source=_source(params=params))

    assert sections is not None
    assert {
        sheet_of(sections=sections, first_day=date(year, 7, 1)) for year in (2010, 2011)
    } == {"Q2 2011-12 VTE Risk Assessments"}


def test_a_file_of_text_is_on_no_sheet() -> None:
    sections = sections_of(source=_source(params=SECTIONED))

    assert sections is not None
    assert sheet_of(sections=sections, first_day=date(2010, 7, 1)) is None


def test_a_block_of_one_cell_is_beside_the_sections() -> None:
    sections = sections_of(
        source=_source(params={**SECTIONED, "beside_sections": "C3:C3"})
    )

    assert sections is not None
    assert sections.beside == Block(
        first=Cell(row=3, column=3), last=Cell(row=3, column=3)
    )


def test_a_section_needs_no_total_of_its_periods_a_percentage_nor_a_mark() -> None:
    sections = sections_of(source=_source(params=SECTIONED))

    assert sections is not None
    assert (sections.period_totals, sections.percentages, sections.marks) == (
        (),
        (),
        (),
    )
    # Nor a sheet, periods below its label, id columns beside them, months
    # named alone, a section of no total, a row after the last nor a block
    # beside, so a file of text is read as before
    assert (sections.sheet, sections.periods_below, sections.untotalled) == (
        None,
        False,
        (),
    )
    assert (sections.ids_beside_periods, sections.months_without_year) == (
        False,
        False,
    )
    assert (sections.after, sections.beside) == ((), None)


def test_each_part_is_read_as_one_line_whatever_its_spaces() -> None:
    params = {
        "sections": " Acute  Trusts ;Independent\nProviders",
        "section_total": " TOTAL ",
    }

    sections = sections_of(source=_source(params=params))

    assert sections is not None
    assert sections.labels == ("Acute Trusts", "Independent Providers")
    assert sections.totals == ("TOTAL",)


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        (
            {"section_total": "TOTAL", "percentages": "share"},
            (
                "params.section_total, params.percentages says how a file in"
                " sections is read, so is given only beside params.sections"
            ),
        ),
        (
            {**SECTIONED, "sections": "Acute Trusts; ; Independent Providers"},
            (
                "params.sections is the label leading each section, the labels"
                " parted by ;, and none of them empty, as a blank field leads no"
                " section: Acute Trusts; ; Independent Providers"
            ),
        ),
        (
            {**SECTIONED, "sections": 2},
            (
                "params.sections is text: the label leading each section, the"
                " labels parted by ;"
            ),
        ),
        (
            {**SECTIONED, "sections": "Acute Trusts; Acute  Trusts"},
            "params.sections names Acute Trusts more than once",
        ),
        (
            {"sections": "Acute Trusts"},
            (
                "params.section_total is the labels the row that ends each section's"
                " rows, its total, gives in any of its id fields, as TOTAL, which a"
                " file in sections gives"
            ),
        ),
        (
            {**SECTIONED, "section_total": "  "},
            (
                "params.section_total is the labels the row that ends each section's"
                " rows, its total, gives in any of its id fields, as TOTAL parted by"
                " ;, and none of them empty, as a blank field ends no section"
            ),
        ),
        (
            {**SECTIONED, "section_total": "TOTAL;"},
            "and none of them empty, as a blank field ends no section: TOTAL;",
        ),
        (
            {**SECTIONED, "section_total": 1},
            (
                "params.section_total is text: the labels the row that ends each"
                " section's rows, its total, gives"
            ),
        ),
        (
            {**SECTIONED, "period_totals": ""},
            (
                "params.period_totals is text: how the period of each group of"
                " columns of totals starts, the starts parted by ;"
            ),
        ),
        (
            {**SECTIONED, "period_totals": "Quarter;;Year"},
            "and none of them empty, which every period starts with: Quarter;;Year",
        ),
        (
            {**SECTIONED, "percentages": True},
            (
                "params.percentages is text: the name of each column written as"
                " percentages, the names parted by ;"
            ),
        ),
        (
            {**SECTIONED, "percentages": "share;"},
            "and none of them empty, as no column is named so: share;",
        ),
        (
            {**SECTIONED, "marks": 0},
            (
                "params.marks is text: each text written in place of a period's"
                " figures, the texts parted by ;"
            ),
        ),
        (
            {**SECTIONED, "marks": "-; ;Nil return"},
            "and none of them empty, as a blank field is no figure: -; ;Nil return",
        ),
        (
            {"marks": "-"},
            (
                "params.marks says how a file in sections is read, so is given only"
                " beside params.sections"
            ),
        ),
        (
            {"periods_below": True, "beside_sections": "A1:B2"},
            (
                "params.periods_below, params.beside_sections says how a file in"
                " sections is read, so is given only beside params.sections"
            ),
        ),
        (
            {**SECTIONED, "sheet": ""},
            (
                "params.sheet is text: the name of the sheet of a workbook the"
                " sections are on"
            ),
        ),
        (
            {**SECTIONED, "periods_below": "yes"},
            (
                "params.periods_below is true or false: whether each section's"
                " periods are on a row of their own, below its label"
            ),
        ),
        (
            {"months_without_year": True},
            (
                "params.months_without_year says how a file in sections is read, so"
                " is given only beside params.sections"
            ),
        ),
        (
            {**SECTIONED, "ids_beside_periods": True},
            (
                "params.ids_beside_periods says the id columns are named on the row"
                " of the periods, below a section's label, so is true only beside"
                " params.periods_below"
            ),
        ),
        (
            {**SECTIONED, "periods_below": True, "ids_beside_periods": 1},
            (
                "params.ids_beside_periods is true or false: whether the id columns"
                " are named on the row of the periods"
            ),
        ),
        (
            {**SECTIONED, "months_without_year": "July"},
            (
                "params.months_without_year is true or false: whether each group's"
                " period names its month alone, as July"
            ),
        ),
        (
            {**SECTIONED, "untotalled_sections": "Independent Providers; Others"},
            (
                "params.untotalled_sections names Others, which leads no section"
                " params.sections names"
            ),
        ),
        (
            {**SECTIONED, "untotalled_sections": "; Acute Trusts"},
            "and none of them empty, as a blank field leads no section: ; Acute",
        ),
        (
            {**SECTIONED, "after_sections": "England; TOTAL"},
            (
                "params.after_sections names TOTAL, which params.sections or"
                " params.section_total names too, so the row would be read as both"
            ),
        ),
        (
            {**SECTIONED, "after_sections": "Acute Trusts"},
            "params.after_sections names Acute Trusts, which params.sections or",
        ),
        (
            {**SECTIONED, "after_sections": "England;"},
            "and none of them empty, as a blank field is no row's label: England;",
        ),
        (
            {**SECTIONED, "beside_sections": "AA7"},
            (
                "params.beside_sections is a block of cells beside the sections, its"
                " first and last, as AA7:AB16: '' is not a cell"
            ),
        ),
        (
            {**SECTIONED, "beside_sections": "AA7:ab16"},
            "as AA7:AB16: 'ab16' is not a cell",
        ),
        (
            {**SECTIONED, "beside_sections": "AB7:AA16"},
            (
                "params.beside_sections is a block of cells beside the sections, its"
                " first and last, as AA7:AB16, its first cell above and left of its"
                " last: AB7:AA16"
            ),
        ),
        (
            {**SECTIONED, "beside_sections": "AA16:AB7"},
            "its first cell above and left of its last: AA16:AB7",
        ),
    ],
    ids=[
        "params of sections without them",
        "a label empty",
        "labels not text",
        "a label twice",
        "no total",
        "a total of spaces alone",
        "a total empty among others",
        "a total not text",
        "no start of a total's period",
        "an empty start of a total's period",
        "percentages not text",
        "an empty percentage",
        "marks not text",
        "an empty mark",
        "marks without sections",
        "params of a workbook without sections",
        "a sheet empty",
        "periods below not a flag",
        "months without a year without sections",
        "id columns beside periods not below a label",
        "id columns beside periods not a flag",
        "months without a year not a flag",
        "a section of no total that no label leads",
        "an empty section of no total",
        "a row after the sections read as a total",
        "a row after the sections read as a section",
        "an empty row after the sections",
        "a block of one cell",
        "a block of no cell",
        "a block of its columns backwards",
        "a block of its rows backwards",
    ],
)
def test_params_of_sections_that_could_not_be_read_as_they_say_are_refused(
    params: Mapping[str, str | float | bool], expected: str
) -> None:
    assert expected in _refusal(params=params)
