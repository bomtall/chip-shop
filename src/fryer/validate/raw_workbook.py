from typing import override

from pydantic import Field

from fryer.core.workbook import WorkbookError, open_workbook
from fryer.validate.raw import RawSubject, RawValidator
from fryer.validate.validator import Check, ValidatorName


class RawWorkbook(RawValidator):
    # A workbook the build reads one sheet of: another kind of file, one cut
    # off, or one without the sheet, as when the sheet is renamed, is caught
    # before it is published
    name = ValidatorName.RAW_WORKBOOK

    sheet: str = Field(min_length=1)

    @override
    def check(self, *, subject: RawSubject) -> Check:
        with subject.read() as stream:
            data = stream.read()
        try:
            workbook = open_workbook(data=data)
        except WorkbookError as error:
            passed, measured = False, str(error)
        else:
            sheets = workbook.reader.sheet_names
            passed = self.sheet in sheets
            measured = (
                f"an {workbook.format.upper()} workbook of sheets {', '.join(sheets)}"
            )
        return Check(
            validator=self.name,
            column_name=None,
            passed=passed,
            measured=measured,
            expected=f"an XLSX, ODS or XLS workbook with a sheet named {self.sheet}",
        )
