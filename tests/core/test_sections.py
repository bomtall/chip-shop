from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.sections import Sections, SectionsError, sections_of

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
    with pytest.raises(SectionsError) as raised:
        sections_of(source=_source(params=params))
    return str(raised.value)


def test_a_source_without_sections_reads_its_file_as_before() -> None:
    assert sections_of(source=_source(params={"media_type": "text/csv"})) is None


def test_a_file_in_sections_is_read_as_its_params_say() -> None:
    params = {
        **SECTIONED,
        "period_totals": "Quarter; Year",
        "percentages": "assessed_percentage",
    }

    assert sections_of(source=_source(params=params)) == Sections(
        labels=("Acute Trusts", "Independent Providers"),
        total="TOTAL",
        period_totals=("Quarter", "Year"),
        percentages=("assessed_percentage",),
    )


def test_a_section_needs_no_total_of_its_periods_nor_a_percentage() -> None:
    sections = sections_of(source=_source(params=SECTIONED))

    assert sections is not None
    assert (sections.period_totals, sections.percentages) == ((), ())


def test_each_part_is_read_as_one_line_whatever_its_spaces() -> None:
    params = {**SECTIONED, "sections": " Acute  Trusts ;Independent\nProviders"}

    sections = sections_of(source=_source(params=params))

    assert sections is not None
    assert sections.labels == ("Acute Trusts", "Independent Providers")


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
            "params.sections is text, the label of each section, each parted",
        ),
        (
            {**SECTIONED, "sections": 2},
            "params.sections is text, the label of each section",
        ),
        (
            {**SECTIONED, "sections": "Acute Trusts; Acute  Trusts"},
            "params.sections names Acute Trusts more than once",
        ),
        (
            {"sections": "Acute Trusts"},
            (
                "params.section_total is the first field of the row that ends each"
                " section's rows, its total, as TOTAL"
            ),
        ),
        (
            {**SECTIONED, "section_total": "TOTAL; Total"},
            "params.section_total is the first field of the row that ends each",
        ),
        (
            {**SECTIONED, "period_totals": ""},
            "params.period_totals is text, how the period of each group",
        ),
        (
            {**SECTIONED, "percentages": True},
            "params.percentages is text, the name of each column written",
        ),
    ],
    ids=[
        "params of sections without them",
        "a label empty",
        "labels not text",
        "a label twice",
        "no total",
        "two totals",
        "an empty start of a total's period",
        "percentages not text",
    ],
)
def test_params_of_sections_that_could_not_be_read_as_they_say_are_refused(
    params: Mapping[str, str | float | bool], expected: str
) -> None:
    assert expected in _refusal(params=params)
