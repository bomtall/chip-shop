import csv
import io
import zipfile
from typing import TYPE_CHECKING, override

from pydantic import Field

from fryer.core.zip_members import (
    UNREADABLE,
    Members,
    member_chunks,
    named_members,
)
from fryer.validate.raw import RawSubject, RawValidator
from fryer.validate.validator import Check, ValidatorName, measured_text

if TYPE_CHECKING:
    from typing import BinaryIO

# What reading a member as CSV raises, besides what reading the zip does; text
# that is not UTF-8 raises a UnicodeDecodeError, which UNREADABLE holds
NOT_CSV = (*UNREADABLE, csv.Error)


class RawZipMembers(RawValidator):
    # A zip cut off, or one whose members do not read back as written, is
    # caught here, as is one that does not hold what the build reads, or holds
    # it unsafely
    name = ValidatorName.RAW_ZIP_MEMBERS

    members: Members

    @override
    def check(self, *, subject: RawSubject) -> Check:
        with subject.read() as stream:
            try:
                measured = self._read(stream=stream)
                passed = True
            except UNREADABLE as error:
                measured = f"not read: {error}"
                passed = False
        return Check(
            validator=self.name,
            column_name=None,
            passed=passed,
            measured=measured,
            expected=(
                f"a whole zip whose members named {self.members.prefix}..."
                f"{self.members.suffix} are safely named and read back as written"
            ),
        )

    def _read(self, *, stream: BinaryIO) -> str:
        # Every member the build reads, read through, so its CRC is checked
        with zipfile.ZipFile(stream) as archive:
            named = named_members(archive=archive, members=self.members)
            size = sum(
                len(chunk)
                for info in named
                for chunk in member_chunks(archive=archive, info=info)
            )
        return (
            f"{measured_text(value=len(named))} members of"
            f" {measured_text(value=size)} bytes"
        )


class RawZipFieldCount(RawValidator):
    # The build reads each member by its header row, or by position as the
    # declared columns where it has none; a row with fewer fields than that
    # would be read with the rest left null
    name = ValidatorName.RAW_ZIP_FIELD_COUNT

    members: Members
    # The fields every row has where the members have no header row, the
    # declared columns; None where each member's first row says
    fields: int | None = Field(ge=1)

    @override
    def check(self, *, subject: RawSubject) -> Check:
        with subject.read() as stream:
            try:
                other = self._other_rows(stream=stream)
                passed = other == 0
                measured = measured_text(value=other)
            except NOT_CSV as error:
                passed = False
                measured = f"not readable as CSV: {error}"
        return Check(
            validator=self.name,
            column_name=None,
            passed=passed,
            measured=measured,
            expected=(
                "every row of every member has as many fields as its header"
                if self.fields is None
                else f"every row of every member has {self.fields} fields"
            ),
        )

    def _other_rows(self, *, stream: BinaryIO) -> int:
        with zipfile.ZipFile(stream) as archive:
            return sum(
                _other_rows(archive=archive, info=info, fields=self.fields)
                for info in named_members(archive=archive, members=self.members)
            )


def _other_rows(
    *, archive: zipfile.ZipFile, info: zipfile.ZipInfo, fields: int | None
) -> int:
    # A row at a time, so a member larger than memory is judged; strict, so a
    # quote left open is an error, not a field that runs to the end
    with archive.open(info) as member:
        text = io.TextIOWrapper(member, encoding="utf-8-sig", newline="")
        # A byte order mark is dropped, as the build drops it
        rows = csv.reader(text, strict=True)
        width = len(next(rows, [])) if fields is None else fields
        return sum(len(row) != width for row in rows)
