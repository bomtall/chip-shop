from xml.sax.saxutils import quoteattr

import pytest

from fryer.clean.error import CleanError
from fryer.clean.unread_cells import NAN, NO_REFERENCE, UNKEPT, unread_cells
from tests.core.workbooks import (
    CAPPED,
    DATE_STYLE,
    FORMATTED_STYLE,
    MAIN,
    OWN_FORMAT,
    RELATIONS,
    Crafted,
    Error,
    Formatted,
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
# The namespace of strict OOXML, which some programs write in place of Excel's,
# and of its relationships
STRICT = "http://purl.oclc.org/ooxml/spreadsheetml/main"
STRICT_RELATIONS = "http://purl.oclc.org/ooxml/officeDocument/relationships"


def _found(*, data: bytes) -> list[str]:
    return [each.reference for each in unread_cells(data=data, sheet=SHEET).unread]


def _cell(*, cell: Crafted) -> bytes:
    # A sheet of two texts, the first of the shared strings and another, and
    # the cell
    return xlsx(
        sheets=[Sheet(name=SHEET, cells={"A1": "first", "A2": "second", "B2": cell})]
    )


def test_an_error_or_a_formula_with_no_value_kept_is_found() -> None:
    # In the sheet read alone, not the cover's
    found = unread_cells(data=xlsx(sheets=SHEETS), sheet=SHEET).unread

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
    ).unread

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
    # Which fastexcel reads as the date 1899-12-30 where it is styled as one
    found = unread_cells(
        data=_cell(cell=Crafted(attributes=attributes, xml=f"<v>{written}</v>")),
        sheet=SHEET,
    ).unread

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


# How NHS England's referral to treatment gives a median or a percentile wait
# past its last band: the number 104 under a format that shows it as 104+
CAPS = [
    Sheet(
        name=SHEET,
        cells={
            "A1": "Median",
            "A2": Formatted(value=12.5, format=CAPPED),
            "A3": Formatted(value=104, format=CAPPED),
            "B3": Formatted(value=7, format="0.00E+00"),
            "A4": Formatted(value=104, format=CAPPED),
        },
    )
]


# Each as its cell is named, and the cap it reads as
CAPS_SHOWN = [("A3", "104+"), ("A4", "104+")]


def _shown(*, data: bytes) -> list[tuple[str, str]]:
    found = unread_cells(data=data, sheet=SHEET).shown
    return [(each.cell.reference(), each.text) for each in found]


def test_a_number_its_format_shows_as_a_cap_is_read_as_the_cap() -> None:
    # Each in the sheet's order, and no other number, as 12.5 under the same
    # format or 7 under one with a + of an exponent's
    found = unread_cells(data=xlsx(sheets=CAPS), sheet=SHEET)

    assert found.unread == ()
    assert _shown(data=xlsx(sheets=CAPS)) == CAPS_SHOWN


def test_a_number_its_format_shows_as_a_cap_not_its_own_fails_the_build() -> None:
    sheets = [Sheet(name=SHEET, cells={"A2": Formatted(value=110, format=CAPPED)})]

    found = unread_cells(data=xlsx(sheets=sheets), sheet=SHEET)

    assert [each.reference for each in found.unread] == ["A2"]
    assert "which shows it as 104+, a cap that is not its own" in found.unread[0].holds
    assert found.shown == ()


def test_a_capped_number_in_a_cell_of_no_reference_fails_the_build() -> None:
    # Which calamine places by its order, so it is not read as another cell's
    data = changed(
        data=xlsx(sheets=CAPS),
        member="xl/worksheets/sheet1.xml",
        old='<c r="A4"',
        new="<c",
    )

    found = unread_cells(data=data, sheet=SHEET)

    assert [each.reference for each in found.unread] == [NO_REFERENCE]
    assert found.unread[0].holds == (
        "the number 104 under a format that shows it as 104+, in a cell whose place"
        " is not said, so it is read as neither"
    )


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(f"{RELATIONS}/styles", f"{STRICT_RELATIONS}/styles", id="strict"),
        pytest.param('Target="styles.xml"', 'Target="/xl/styles.xml"', id="from root"),
    ],
)
def test_the_styles_are_found_as_the_workbook_relates_them(old: str, new: str) -> None:
    data = changed(
        data=xlsx(sheets=CAPS), member="xl/_rels/workbook.xml.rels", old=old, new=new
    )

    assert _shown(data=data) == CAPS_SHOWN


@pytest.mark.parametrize(
    ("member", "old", "new"),
    [
        pytest.param(
            "xl/_rels/workbook.xml.rels",
            f'<Relationship Id="rIdStyles" Type="{RELATIONS}/styles"'
            ' Target="styles.xml"/>',
            "",
            id="no styles",
        ),
        pytest.param(
            "xl/styles.xml",
            '<xf numFmtId="164" applyNumberFormat="1"/>',
            '<xf applyNumberFormat="1"/>',
            id="a style of the general format",
        ),
    ],
)
def test_a_number_of_no_format_that_shows_a_cap_is_read_as_the_number(
    member: str, old: str, new: str
) -> None:
    data = changed(data=xlsx(sheets=CAPS), member=member, old=old, new=new)

    assert unread_cells(data=data, sheet=SHEET).shown == ()


def test_a_conditional_formats_number_format_is_not_a_cells() -> None:
    # Though it gives a cell's own format's id a format that shows a cap, as
    # the differences a conditional format makes are listed apart
    sheets = [Sheet(name=SHEET, cells={"A2": Formatted(value=104, format="0.0")})]
    capped = f'<numFmt numFmtId="{OWN_FORMAT}" formatCode={quoteattr(CAPPED)}/>'
    data = changed(
        data=xlsx(sheets=sheets),
        member="xl/styles.xml",
        old="</styleSheet>",
        new=f'<dxfs count="1"><dxf>{capped}</dxf></dxfs></styleSheet>',
    )

    assert unread_cells(data=data, sheet=SHEET).shown == ()


def test_a_text_under_a_format_that_shows_a_cap_is_read_as_the_text() -> None:
    # As NHS England styles the - of a wait too few to give, which no number
    # section of a format shows
    cell = Crafted(attributes=f's="{FORMATTED_STYLE}" t="s"', xml="<v>0</v>")
    data = xlsx(sheets=[Sheet(name=SHEET, cells={**CAPS[0].cells, "C1": cell})])

    assert _shown(data=data) == CAPS_SHOWN
