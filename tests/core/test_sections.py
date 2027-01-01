from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.sections import Sections, sections_of
from fryer.core.sheet_layout import LayoutError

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
    )


def test_a_section_needs_no_total_of_its_periods_a_percentage_nor_a_mark() -> None:
    sections = sections_of(source=_source(params=SECTIONED))

    assert sections is not None
    assert (sections.period_totals, sections.percentages, sections.marks) == (
        (),
        (),
        (),
    )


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
                "params.section_total is how the row that ends each section's rows,"
                " its total, writes its label, as TOTAL, which a file in sections"
                " gives"
            ),
        ),
        (
            {**SECTIONED, "section_total": "  "},
            (
                "params.section_total is how the row that ends each section's rows,"
                " its total, writes its label in any of its id fields, as TOTAL, the"
                " labels parted by ;, and none of them empty, as a blank field ends"
                " no section"
            ),
        ),
        (
            {**SECTIONED, "section_total": "TOTAL;"},
            "and none of them empty, as a blank field ends no section: TOTAL;",
        ),
        (
            {**SECTIONED, "section_total": 1},
            (
                "params.section_total is text: how the row that ends each section's"
                " rows, its total, writes its label"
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
    ],
)
def test_params_of_sections_that_could_not_be_read_as_they_say_are_refused(
    params: Mapping[str, str | float | bool], expected: str
) -> None:
    assert expected in _refusal(params=params)
