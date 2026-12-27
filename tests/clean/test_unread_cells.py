import pytest

from fryer.clean.error import CleanError
from fryer.clean.unread_cells import unread_cells
from tests.core.workbooks import MAIN, Error, Formula, Sheet, members_of, xlsx, zipped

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


def _changed(*, data: bytes, member: str, old: str, new: str) -> bytes:
    members = members_of(data=data)
    text = members[member].decode()
    assert old in text
    return zipped(members={**members, member: text.replace(old, new)})


def test_an_error_or_a_formula_with_no_value_kept_is_found() -> None:
    # In the sheet read alone, not the cover's
    assert unread_cells(data=xlsx(sheets=SHEETS), sheet=SHEET) == ["A2", "C3", "A4"]


def test_a_sheet_with_neither_has_none() -> None:
    data = xlsx(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", "A2": 1.5})])

    assert unread_cells(data=data, sheet=SHEET) == []


def test_a_sheet_named_from_the_root_of_the_zip_is_found() -> None:
    data = _changed(
        data=xlsx(sheets=SHEETS),
        member="xl/_rels/workbook.xml.rels",
        old='Target="worksheets/sheet2.xml"',
        new='Target="/xl/worksheets/sheet2.xml"',
    )

    assert unread_cells(data=data, sheet=SHEET) == ["A2", "C3", "A4"]


def test_a_sheet_in_the_strict_namespace_is_read_alike() -> None:
    data = xlsx(sheets=SHEETS)
    for member in ("xl/workbook.xml", "xl/worksheets/sheet2.xml"):
        data = _changed(data=data, member=member, old=MAIN, new=STRICT)

    assert unread_cells(data=data, sheet=SHEET) == ["A2", "C3", "A4"]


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
    data = _changed(data=xlsx(sheets=SHEETS), member=member, old=old, new=new)

    with pytest.raises(CleanError) as raised:
        unread_cells(data=data, sheet=SHEET)

    assert f"the XML of sheet {SHEET} does not read" in str(raised.value)
