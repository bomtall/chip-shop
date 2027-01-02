import pytest

from fryer.core.workbook import WorkbookFormat
from fryer.validate.raw_workbook import RawWorkbook
from fryer.validate.validator import Check, ValidatorName
from tests.clean.visits import CELLS, SHEET, visits
from tests.core.workbooks import FORMATS, zipped
from tests.validate.raw_subjects import raw_subject_of

EXPECTED = "an XLSX, ODS or XLS workbook with a sheet named Table_1"


def _checked(*, data: bytes) -> Check:
    return RawWorkbook(sheet=SHEET).check(
        subject=raw_subject_of(data=data, previous_size=None)
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_workbook_holding_its_sheet_passes(form: WorkbookFormat) -> None:
    assert _checked(data=visits(form=form, cells=CELLS, merged=())) == Check(
        validator=ValidatorName.RAW_WORKBOOK,
        column_name=None,
        passed=True,
        measured=f"an {form.upper()} workbook of sheets Cover, Table_1",
        expected=EXPECTED,
    )


def test_a_workbook_without_its_sheet_fails() -> None:
    # As when a release renames it
    check = RawWorkbook(sheet="Table_2").check(
        subject=raw_subject_of(
            data=visits(form=WorkbookFormat.ODS, cells=CELLS, merged=()),
            previous_size=None,
        )
    )

    assert not check.passed
    assert check.measured == "an ODS workbook of sheets Cover, Table_1"


@pytest.mark.parametrize(
    ("data", "measured"),
    [
        pytest.param(
            b"<!doctype html><p>Not found</p>",
            "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound file",
            id="an error page",
        ),
        pytest.param(
            zipped(members={"data.csv": "id\n1\n"}),
            "not an XLSX, ODS or XLS workbook: a zip with neither",
            id="another zip",
        ),
        pytest.param(
            visits(form=WorkbookFormat.XLSX, cells=CELLS, merged=())[:-200],
            "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound file",
            id="a workbook cut off",
        ),
        # Its header, table of sectors and directory, with no stream after them
        pytest.param(
            visits(form=WorkbookFormat.XLS, cells=CELLS, merged=())[:1536],
            "not a readable XLS workbook",
            id="an XLS workbook cut off",
        ),
    ],
)
def test_what_is_no_workbook_fails(data: bytes, measured: str) -> None:
    check = _checked(data=data)

    assert not check.passed
    assert check.measured is not None
    assert measured in check.measured
    assert check.expected == EXPECTED
