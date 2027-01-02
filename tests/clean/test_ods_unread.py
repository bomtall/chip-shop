from datetime import date, time

import pytest

from fryer.clean import ods_unread as ods_unread_module
from fryer.clean.error import CleanError
from fryer.clean.ods_unread import OFFICE, TABLE, TIMED, ods_unread
from fryer.core.workbook import ODS_CONTENT as CONTENT
from tests.core.workbooks import (
    Crafted,
    Duration,
    Sheet,
    Value,
    changed,
    members_of,
    ods,
    zipped,
)

SHEET = "Table 1"
# A row as the writer writes it, by the text of its first cell
SECOND_ROW = (
    '<table:table-row><table:table-cell office:value-type="string">'
    "<text:p>second</text:p>"
)


def _book(*, cells: dict[str, Value]) -> bytes:
    # The sheet read between two others, each holding a time of its own
    return ods(
        sheets=[
            Sheet(name="Cover", cells={"A1": "Cover", "B2": time(9, 0)}),
            Sheet(name=SHEET, cells={"A1": "Rate", "A2": "second", **cells}),
            Sheet(name="Notes", cells={"A1": "Notes", "B2": time(9, 0)}),
        ]
    )


def _alone(*, cells: dict[str, Value]) -> bytes:
    # The sheet read alone, holding nothing else the check of its bytes would
    # take for what the walk finds, so each case is told by its own way
    return ods(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", **cells})])


def _found(*, data: bytes) -> dict[str, str]:
    return {each.reference: each.holds for each in ods_unread(data=data, sheet=SHEET)}


def _boolean(*, written: str) -> Crafted:
    return Crafted(
        attributes=f'office:value-type="boolean" office:boolean-value="{written}"',
        xml="<text:p>TRUE</text:p>",
    )


def _repeated(*, times: str) -> Crafted:
    return Crafted(
        attributes=(
            f'office:value-type="string" table:number-columns-repeated="{times}"'
        ),
        xml="<text:p>again</text:p>",
    )


def test_a_file_of_text_numbers_and_dates_has_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Told so from its bytes, with no walk of its XML, though its text holds
    # the words a time's or a boolean's type is, not between quotes
    monkeypatch.delattr(ods_unread_module, "_Walk")
    cells: dict[str, Value] = {
        "B1": 1.5,
        "C1": date(2024, 1, 31),
        "D1": "the time, in part-time and full-time, boolean",
    }

    assert _found(data=_alone(cells=cells)) == {}


def test_a_sheet_of_text_numbers_dates_and_flags_has_none() -> None:
    cells: dict[str, Value] = {"B1": 1.5, "C1": date(2024, 1, 31), "D1": True}

    assert _found(data=_book(cells={**cells, "E1": False})) == {}


@pytest.mark.parametrize(
    "cell",
    [
        Duration(text="PT08H34M00S"),
        Duration(text="PT1H"),
        Duration(text="PT100H00M00S"),
        Duration(text="P1DT2H"),
        Duration(text="-PT1H"),
        time(12, 30, 5),
    ],
    ids=str,
)
def test_a_time_however_written_is_found(cell: Value) -> None:
    # In the sheet read alone, as fastexcel reads it as empty unless written
    # in full, and gives even one so written no text
    assert _found(data=_book(cells={"B2": cell})) == {"B2": TIMED}


@pytest.mark.parametrize("written", ["1", "0", "TRUE", " true", "yes", ""])
def test_a_boolean_written_other_than_true_or_false_is_found(written: str) -> None:
    # Which fastexcel reads as false, but for TRUE, which ODS does not allow
    assert _found(data=_book(cells={"B2": _boolean(written=written)})) == {
        "B2": (
            f"a boolean written {written!r}, not true or false, which fastexcel may"
            " read as false"
        )
    }


def test_a_boolean_with_no_value_is_found() -> None:
    cell = Crafted(attributes='office:value-type="boolean"', xml="<text:p>X</text:p>")

    assert list(_found(data=_book(cells={"B2": cell}))) == ["B2"]


@pytest.mark.parametrize("times", ["0", "00", "+0", "-1", "1.5", "abc", ""])
def test_a_cell_repeated_other_than_a_whole_number_of_times_is_found(
    times: str,
) -> None:
    # Which fastexcel reads as no cell, where it reads the file at all
    assert _found(data=_book(cells={"B2": _repeated(times=times)})) == {
        "B2": (
            f"a cell repeated {times!r} times, where ODS repeats one a whole number"
            " of times from 1, and fastexcel reads 0 times as none"
        )
    }


@pytest.mark.parametrize("times", ["3", "03", "+3"])
def test_the_cells_after_a_repeated_one_are_named_where_they_stand(
    times: str,
) -> None:
    # The time the writer puts after B2's cell stands after its repeats
    cells: dict[str, Value] = {"B2": _repeated(times=times), "C2": time(12, 0)}

    assert _found(data=_book(cells=cells)) == {"E2": TIMED}


@pytest.mark.parametrize("times", ["0", "-1"])
def test_a_row_repeated_other_than_a_whole_number_of_times_is_found(
    times: str,
) -> None:
    # Which fastexcel reads as no row, moving the rows below it up
    data = changed(
        data=_book(cells={"A3": "below"}),
        member=CONTENT,
        old=SECOND_ROW,
        new=SECOND_ROW.replace(
            "<table:table-row>",
            f'<table:table-row table:number-rows-repeated="{times}">',
        ),
    )

    assert _found(data=data) == {
        "A2": (
            f"the start of a row repeated {times!r} times, where ODS repeats one a"
            " whole number of times from 1, and fastexcel reads 0 times as none"
        )
    }


def test_the_rows_after_a_repeated_one_are_named_where_they_stand() -> None:
    data = changed(
        data=_book(cells={"B3": time(12, 0)}),
        member=CONTENT,
        old=SECOND_ROW,
        new=SECOND_ROW.replace(
            "<table:table-row>", '<table:table-row table:number-rows-repeated="3">'
        ),
    )

    assert _found(data=data) == {"B5": TIMED}


def test_a_cell_before_the_sheets_first_row_is_not_read() -> None:
    # As it stands in no row
    opening = f'<table:table table:name="{SHEET}">'
    data = changed(
        data=_book(cells={}),
        member=CONTENT,
        old=opening,
        new=f'{opening}<table:table-cell office:value-type="time"/>',
    )

    assert _found(data=data) == {}


@pytest.mark.parametrize(
    "attributes",
    [
        "office:value-type='time'",
        'office:value-type="&#116;ime"',
        "table:number-columns-repeated = '0'",
        'table:number-columns-repeated ="0"',
    ],
    ids=["in single quotes", "by a reference", "repeated 0 in quotes", "spaced"],
)
def test_a_cell_written_otherwise_than_as_libreoffice_writes_one_is_found(
    attributes: str,
) -> None:
    # However its attributes are written, as XML reads them
    cell = Crafted(attributes=attributes, xml="<text:p>x</text:p>")

    assert list(_found(data=_alone(cells={"B2": cell}))) == ["B2"]


# A namespace of none of ODF's, to which a crafted file may bind a prefix
OTHER = "urn:example:other"


@pytest.mark.parametrize(
    "attributes",
    [
        f'xmlns:office="{OTHER}" office:value-type="time" office:time-value="PT1H"',
        f'xmlns:office="{OTHER}" office:value-type="boolean" office:boolean-value="1"',
        f'xmlns:table="{OTHER}" table:number-columns-repeated="0"',
        f'xmlns:o="{OFFICE}" o:value-type="time" o:time-value="PT08H00M00S"',
        f'xmlns:t="{TABLE}" t:number-columns-repeated="0"',
    ],
    ids=[
        "a time of office bound elsewhere",
        "a boolean of office bound elsewhere",
        "a repeat of table bound elsewhere",
        "a time of office's namespace under another prefix",
        "a repeat of table's namespace under another prefix",
    ],
)
def test_a_cell_found_by_either_its_prefix_or_its_namespace_is_found(
    attributes: str,
) -> None:
    # fastexcel reads each attribute by its name as written, prefix and all,
    # as the first three it misreads, and XML by its namespace, as the last
    # two, which fastexcel passes over
    cell = Crafted(attributes=attributes, xml="<text:p>x</text:p>")

    assert list(_found(data=_alone(cells={"B2": cell}))) == ["B2"]


def test_an_attribute_of_no_prefix_is_of_neither_reading() -> None:
    # Of no namespace, even where the element's default is office's, as XML
    # gives none to an attribute without a prefix, and with no prefix for
    # fastexcel to match, so the cell has no type to either, and no time
    cell = Crafted(
        attributes=f'xmlns="{OFFICE}" value-type="time"', xml="<text:p>x</text:p>"
    )

    assert _found(data=_alone(cells={"B2": cell})) == {}


@pytest.mark.parametrize(
    ("attributes", "written", "bound"),
    [
        (f'xmlns:table="{OTHER}" table:number-columns-repeated="3"', "3 times", "once"),
        (f'xmlns:t="{TABLE}" t:number-columns-repeated="3"', "once", "3 times"),
    ],
    ids=["table bound elsewhere", "table's namespace under another prefix"],
)
def test_a_repeat_that_only_one_reading_gives_is_found(
    attributes: str, written: str, bound: str
) -> None:
    # Which fastexcel and XML would repeat otherwise, the only oddity of its
    # file, so its bytes alone send it to be walked. The time after it stands
    # where fastexcel puts it, after its repeats as written
    cell = Crafted(attributes=attributes, xml="<text:p>again</text:p>")
    cells: dict[str, Value] = {"B2": cell, "C2": "after"}

    assert _found(data=_alone(cells=cells)) == {
        "B2": (
            f"a cell repeated {written} by its prefix, as fastexcel reads it, and"
            f" {bound} by its namespace, a prefix bound to another namespace"
            " parting them"
        )
    }


def test_a_repeat_of_table_bound_elsewhere_with_spaces_is_found() -> None:
    # The binding written otherwise than as LibreOffice writes one, with a
    # space before its =, so its bytes send the file to be walked. The repeat
    # of the empty rows to the sheet's end, of that table too, is found after
    declared = f'xmlns:table="{TABLE}"'
    cell = Crafted(
        attributes='table:number-columns-repeated="3"', xml="<text:p>again</text:p>"
    )
    data = changed(
        data=_alone(cells={"B2": cell}),
        member=CONTENT,
        old=declared,
        new=f'xmlns:table ="{OTHER}"',
    )

    assert list(_found(data=data)) == ["B2", "A3"]


def test_a_prefix_longer_than_table_is_no_binding_of_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # As LibreOffice binds tableooo to a namespace of its own, which leaves
    # the file told plain from its bytes, with no walk
    monkeypatch.delattr(ods_unread_module, "_Walk")
    declared = f'xmlns:table="{TABLE}"'
    data = changed(
        data=_alone(cells={"B1": 1.5}),
        member=CONTENT,
        old=declared,
        new=f'xmlns:tableooo="http://openoffice.org/2009/table" {declared}',
    )

    assert _found(data=data) == {}


def test_the_cells_after_a_repeat_of_table_bound_elsewhere_stand_as_read() -> None:
    # By its name as written, as fastexcel reads three cells of it, so the
    # time after it stands at E2
    repeated = Crafted(
        attributes=f'xmlns:table="{OTHER}" table:number-columns-repeated="3"',
        xml="<text:p>again</text:p>",
    )

    cells: dict[str, Value] = {"B2": repeated, "C2": time(12, 0)}
    assert list(_found(data=_alone(cells=cells))) == ["B2", "E2"]


def test_a_time_typed_by_an_entity_the_file_declares_is_found() -> None:
    declaration = '<?xml version="1.0" encoding="UTF-8"?>'
    data = changed(
        data=_alone(
            cells={"B2": Crafted(attributes='office:value-type="&t;"', xml="")}
        ),
        member=CONTENT,
        old=declaration,
        new=f'{declaration}<!DOCTYPE doc [<!ENTITY t "time">]>',
    )

    assert _found(data=data) == {"B2": TIMED}


def test_a_time_in_xml_written_as_utf_16_is_found() -> None:
    # Whose bytes hold no "time" in ASCII
    members = members_of(data=_alone(cells={"B2": time(12, 0)}))
    text = members[CONTENT].decode().replace('encoding="UTF-8"', 'encoding="UTF-16"')
    data = zipped(members={**members, CONTENT: text.encode("utf-16")})

    assert _found(data=data) == {"B2": TIMED}


def test_text_that_reads_repeated_is_no_repeat() -> None:
    # Walked, as the word is no repeat's, and found to hold none
    data = _alone(cells={"B2": "repeated, as number-rows-repeated"})

    assert _found(data=data) == {}


@pytest.mark.parametrize(
    ("old", "new"),
    [("</office:body>", ""), ("<?xml", "<?xml version")],
    ids=["its XML cut off", "its declaration broken"],
)
def test_a_sheet_whose_xml_does_not_read_fails_the_build(old: str, new: str) -> None:
    # The time makes its XML walked
    data = changed(
        data=_book(cells={"B2": time(12, 0)}), member=CONTENT, old=old, new=new
    )

    with pytest.raises(CleanError) as raised:
        ods_unread(data=data, sheet=SHEET)

    assert f"the XML of sheet {SHEET} does not read" in str(raised.value)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('encoding="UTF-8"?>', 'encoding="UTF-8"'),
        ('number-rows-repeated="1048000">', 'number-rows-repeated="1048000'),
    ],
    ids=["its declaration unended", "a repeat's count unended"],
)
def test_xml_cut_off_in_its_declaration_or_a_count_is_walked_and_fails(
    old: str, new: str
) -> None:
    # Even holding nothing else the walk finds
    members = members_of(data=_alone(cells={"B1": 1.5}))
    text = members[CONTENT].decode()
    assert text.count(old) == 1
    cut = text.replace(old, new).partition(new)
    data = zipped(members={**members, CONTENT: cut[0] + cut[1]})

    with pytest.raises(CleanError) as raised:
        ods_unread(data=data, sheet=SHEET)

    assert f"the XML of sheet {SHEET} does not read" in str(raised.value)


def test_a_file_with_no_sheets_xml_fails_the_build() -> None:
    members = members_of(data=_book(cells={}))
    data = zipped(members={k: v for k, v in members.items() if k != CONTENT})

    with pytest.raises(CleanError) as raised:
        ods_unread(data=data, sheet=SHEET)

    assert f"the XML of sheet {SHEET} does not read: KeyError" in str(raised.value)
