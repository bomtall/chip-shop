import pytest

from fryer.core.workbook import (
    COMPOUND_FILE,
    WorkbookError,
    WorkbookFormat,
    open_workbook,
)
from tests.core.workbooks import FORMATS, Sheet, workbook, zipped

SHEETS = [
    Sheet(name="Cover", cells={"A1": "Synthetic"}),
    Sheet(name="Table 1", cells={}),
]


@pytest.mark.parametrize("form", FORMATS)
def test_a_workbook_opens_as_what_it_is(form: WorkbookFormat) -> None:
    opened = open_workbook(data=workbook(form=form, sheets=SHEETS))

    assert opened.format == form
    assert opened.reader.sheet_names == ["Cover", "Table 1"]


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"<!doctype html><p>Not found</p>", id="an error page"),
        pytest.param(b"", id="nothing"),
        # A compound file starts with all eight bytes of its signature
        pytest.param(COMPOUND_FILE[:4] + bytes(508), id="half a signature"),
    ],
)
def test_what_is_neither_a_zip_nor_a_compound_file_is_no_workbook(data: bytes) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert (
        "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound file"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "members",
    [
        pytest.param({"data.csv": "id\n1\n"}, id="a zip of a CSV"),
        # An XLSB file keeps its list of sheets as binary
        pytest.param({"xl/workbook.bin": b"\x83\x01\x00"}, id="an XLSB"),
        pytest.param({"mimetype": "application/zip"}, id="a mimetype alone"),
    ],
)
def test_a_zip_of_another_kind_is_no_workbook(members: dict[str, str | bytes]) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=zipped(members=members))

    assert (
        "not an XLSX, ODS or XLS workbook: a zip with neither xl/workbook.xml nor"
        " content.xml and mimetype"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("data", "form"),
    [
        (zipped(members={"xl/workbook.xml": "<workbook"}), "XLSX"),
        (
            zipped(members={"mimetype": "text/plain", "content.xml": "<content/>"}),
            "ODS",
        ),
        # A compound file's header and nothing after it, so no stream of cells
        (COMPOUND_FILE + bytes(504), "XLS"),
    ],
    ids=["xlsx", "ods", "xls"],
)
def test_a_workbook_fastexcel_cannot_read_is_refused(data: bytes, form: str) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert f"not a readable {form} workbook" in str(raised.value)
