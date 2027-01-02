import pytest

from fryer.clean.error import CleanError
from fryer.clean.unread_cells import NAN, UNKEPT, unread_cells
from tests.core.workbooks import (
    DATE_STYLE,
    MAIN,
    Crafted,
    Error,
    Formula,
    Sheet,
    changed,
    xlsx,
)

SHEET = "Table 1"
SHEETS = [
    Sheet(name="Cover", cells={"A1": Error(text="#REF!")}),
    Sheet(
        name=SHEET,
        cells={
            "A1": "Rate",
            "B1": 2.5,
            "A2": Error(text="#N/A"),
            "B2": Formula(formula="B1*2", value=5.0),
            "C3": Formula(formula="B1*3", value=None),
            "A4": Error(text="#DIV/0!"),
        },
    ),
]
# The namespace of strict OOXML, which some programs write in place of Excel's
STRICT = "http://purl.oclc.org/ooxml/spreadsheetml/main"


def _found(*, data: bytes) -> list[str]:
    return [each.reference for each in unread_cells(data=data, sheet=SHEET)]


def _cell(*, cell: Crafted) -> bytes:
    # A sheet of two texts, the first of the shared strings and another, and
    # the cell
    return xlsx(
        sheets=[Sheet(name=SHEET, cells={"A1": "first", "A2": "second", "B2": cell})]
    )


def test_an_error_or_a_formula_with_no_value_kept_is_found() -> None:
    # In the sheet read alone, not the cover's
    found = unread_cells(data=xlsx(sheets=SHEETS), sheet=SHEET)

    assert [each.reference for each in found] == ["A2", "C3", "A4"]
    assert {each.holds for each in found} == {UNKEPT}


def test_a_sheet_with_neither_has_none() -> None:
    data = xlsx(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", "A2": 1.5})])

    assert _found(data=data) == []


@pytest.mark.parametrize(
    "index",
    # The last an Arabic-Indic one, a digit to Python but not to calamine
    ["-1", "1.0", "abc", " 1", "+1", "1e0", "\u0661"],
)
def test_a_text_whose_shared_index_is_no_whole_number_is_found(index: str) -> None:
    # Which fastexcel reads as the first shared string
    found = unread_cells(
        data=_cell(cell=Crafted(attributes='t="s"', xml=f"<v>{index}</v>")),
        sheet=SHEET,
    )

    assert [each.reference for each in found] == ["B2"]
    assert (
        f"the index {index!r} among the shared strings, which is no whole number,"
        " and which fastexcel reads as the first"
    ) == found[0].holds


@pytest.mark.parametrize("index", ["1", "01", ""])
def test_a_text_whose_shared_index_is_a_whole_number_or_none_is_not(
    index: str,
) -> None:
    # As fastexcel reads it, the second shared string, or nothing
    data = _cell(cell=Crafted(attributes='t="s"', xml=f"<v>{index}</v>"))

    assert _found(data=data) == []


@pytest.mark.parametrize("written", ["nan", "NaN", "NAN", "-nan", "+NaN"])
@pytest.mark.parametrize(
    "attributes",
    ["", 't="n"', f's="{DATE_STYLE}"'],
    ids=["a number", "typed", "a date"],
)
def test_a_number_of_nan_is_found(attributes: str, written: str) -> None:
    # Which fastexcel reads as 0 days, midnight, where it is styled as a date
    found = unread_cells(
        data=_cell(cell=Crafted(attributes=attributes, xml=f"<v>{written}</v>")),
        sheet=SHEET,
    )

    assert [each.reference for each in found] == ["B2"]
    assert found[0].holds == NAN


@pytest.mark.parametrize(
    "cell",
    [
        Crafted(attributes=f's="{DATE_STYLE}"', xml="<v>45322.5</v>"),
        Crafted(attributes='t="str"', xml="<f>A1</f><v>nan</v>"),
        Crafted(attributes='t="inlineStr"', xml="<is><t>nan</t></is>"),
    ],
    ids=["a date", "a formula's text", "text of its own"],
)
def test_a_date_or_the_text_nan_is_not(cell: Crafted) -> None:
    assert _found(data=_cell(cell=cell)) == []


def test_a_sheet_named_from_the_root_of_the_zip_is_found() -> None:
    data = changed(
        data=xlsx(sheets=SHEETS),
        member="xl/_rels/workbook.xml.rels",
        old='Target="worksheets/sheet2.xml"',
        new='Target="/xl/worksheets/sheet2.xml"',
    )

    assert _found(data=data) == ["A2", "C3", "A4"]


def test_a_sheet_in_the_strict_namespace_is_read_alike() -> None:
    data = xlsx(sheets=SHEETS)
    for member in ("xl/workbook.xml", "xl/worksheets/sheet2.xml"):
        data = changed(data=data, member=member, old=MAIN, new=STRICT)

    assert _found(data=data) == ["A2", "C3", "A4"]


@pytest.mark.parametrize(
    ("member", "old", "new"),
    [
        pytest.param(
            "xl/_rels/workbook.xml.rels",
            'Target="worksheets/sheet2.xml"',
            'Target="worksheets/sheet9.xml"',
            id="its part missing",
        ),
        pytest.param(
            "xl/_rels/workbook.xml.rels", 'Id="rId2"', 'Id="rId9"', id="no part named"
        ),
        pytest.param(
            "xl/worksheets/sheet2.xml", "</sheetData>", "", id="its XML cut off"
        ),
    ],
)
def test_a_sheet_whose_xml_does_not_read_fails_the_build(
    member: str, old: str, new: str
) -> None:
    data = changed(data=xlsx(sheets=SHEETS), member=member, old=old, new=new)

    with pytest.raises(CleanError) as raised:
        unread_cells(data=data, sheet=SHEET)

    assert f"the XML of sheet {SHEET} does not read" in str(raised.value)
