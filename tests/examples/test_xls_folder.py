from typing import TYPE_CHECKING

import pytest
import xlrd
from pydantic import ValidationError

from fryer.core.workbook import WorkbookFormat, open_workbook
from tests.examples.xls_folder import SHEETS, xls_folder
from tests.examples.zipped import served

if TYPE_CHECKING:
    from pathlib import Path

# How xlrd types a cell of text, of a number, and none
TEXT, NUMBER, EMPTY = xlrd.XL_CELL_TEXT, xlrd.XL_CELL_NUMBER, xlrd.XL_CELL_EMPTY
LISTED = '[[sheets]]\nname = "Figures"\nmerged = ["B1:C1"]\n'


def _folder(*, tmp_path: Path, listed: str) -> Path:
    folder = tmp_path / "2011-Q3"
    folder.mkdir()
    (folder / SHEETS).write_text(listed, encoding="utf-8")
    (folder / "Figures.csv").write_text("Code,July 2011,,\n0A1,-4.5,12,0.5.1\n")
    return folder


def test_a_folder_of_sheets_is_served_as_an_xls_workbook(tmp_path: Path) -> None:
    # A field that is a number a number's cell, as -4.5 and 12, any other a
    # text's, as 0.5.1, which is no number, an empty one no cell, and the
    # cells the list of sheets merges merged
    raw = served(raw=_folder(tmp_path=tmp_path, listed=LISTED), into=tmp_path)

    data = raw.read_bytes()
    sheet = xlrd.open_workbook(file_contents=data, formatting_info=True).sheet_by_name(
        "Figures"
    )

    assert raw.name == "2011-Q3.xls"
    assert open_workbook(data=data).format == WorkbookFormat.XLS
    assert [
        [(cell.ctype, cell.value) for cell in sheet.row(at)] for at in range(2)
    ] == [
        [(TEXT, "Code"), (TEXT, "July 2011"), (EMPTY, ""), (EMPTY, "")],
        [(TEXT, "0A1"), (NUMBER, -4.5), (NUMBER, 12.0), (TEXT, "0.5.1")],
    ]
    assert sheet.merged_cells == [(0, 1, 1, 3)]


@pytest.mark.parametrize(
    ("listed", "expected"),
    [
        (
            LISTED.replace("merged", "merges"),
            "sheets.0.merges\n  Extra inputs are not permitted",
        ),
        ('[[sheets]]\nname = "Figures"\n', "sheets.0.merged\n  Field required"),
        (
            LISTED + 'title = "FIXTURE"\n',
            "sheets.0.title\n  Extra inputs are not permitted",
        ),
    ],
    ids=["a key misspelt", "no merges", "a key more"],
)
def test_a_list_of_sheets_not_written_as_it_reads_is_refused(
    tmp_path: Path, listed: str, expected: str
) -> None:
    # Rather than the workbook written without what it says
    folder = _folder(tmp_path=tmp_path, listed=listed)

    with pytest.raises(ValidationError) as raised:
        xls_folder(folder=folder, to=tmp_path / "2011-Q3.xls")

    assert expected in str(raised.value)
