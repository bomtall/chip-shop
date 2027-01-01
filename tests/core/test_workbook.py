import pytest

from fryer.core.workbook import WorkbookError, WorkbookFormat, open_workbook, panicked
from tests.core.workbooks import FORMATS, Sheet, workbook, zipped

SHEETS = [
    Sheet(name="Cover", cells={"A1": "Synthetic"}),
    Sheet(name="Table 1", cells={}),
]


@pytest.mark.parametrize("form", FORMATS)
def test_an_xlsx_or_ods_workbook_opens_as_what_it_is(form: WorkbookFormat) -> None:
    opened = open_workbook(data=workbook(form=form, sheets=SHEETS))

    assert opened.format == form
    assert opened.reader.sheet_names == ["Cover", "Table 1"]


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"<!doctype html><p>Not found</p>", id="an error page"),
        pytest.param(b"", id="nothing"),
        # An XLS file is a compound file, which fastexcel reads, but whose errors
        # it reads as empty cells with no XML to find them in
        pytest.param(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + bytes(504), id="an XLS"),
    ],
)
def test_what_is_not_a_zip_is_no_workbook(data: bytes) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert "not an XLSX or ODS workbook, as not a zip" in str(raised.value)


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
        "not an XLSX or ODS workbook: a zip with neither xl/workbook.xml nor"
        " content.xml and mimetype"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("members", "form"),
    [
        ({"xl/workbook.xml": "<workbook"}, "XLSX"),
        ({"mimetype": "text/plain", "content.xml": "<content/>"}, "ODS"),
    ],
    ids=["xlsx", "ods"],
)
def test_a_workbook_fastexcel_cannot_read_is_refused(
    members: dict[str, str], form: str
) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=zipped(members=members))

    assert f"not a readable {form} workbook" in str(raised.value)


def test_a_panic_is_known_by_the_module_pyo3_gives_it_and_its_name() -> None:
    # pyo3's class, which no import reaches, stood for by one made as it is;
    # tests/clean/test_sheet_cells.py makes fastexcel raise the real one
    pyo3 = type("PanicException", (BaseException,), {"__module__": "pyo3_runtime"})

    class PanicException(BaseException):
        # Of its name, but in another module
        pass

    assert panicked(error=pyo3())
    assert not panicked(error=PanicException())
    assert not panicked(error=KeyboardInterrupt())
