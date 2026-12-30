import zipfile
from typing import TYPE_CHECKING, Self, override

from pydantic import Field, model_validator

from fryer.core.written_header import starts_with_header
from fryer.core.zip_members import (
    UNREADABLE,
    Members,
    member_chunks,
    named_members,
)
from fryer.validate.csv_rows import NOT_CSV, rows_of_another_width
from fryer.validate.raw import RawSubject, RawValidator
from fryer.validate.validator import Check, ValidatorName, measured_text

if TYPE_CHECKING:
    from typing import BinaryIO

# What reading a member as CSV raises, and what reading the zip does
NOT_ZIPPED_CSV = (*UNREADABLE, *NOT_CSV)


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
    # The build reads each member by its header row, by position as the
    # declared columns where it has none, or by position after a header row
    # it checks as written; a row with fewer fields than that would be read
    # with the rest left null
    name = ValidatorName.RAW_ZIP_FIELD_COUNT

    members: Members
    # The fields every row has where the members have no header row, or one
    # read as text, the declared columns; None where each member's first row
    # says
    fields: int | None = Field(ge=1)
    # The first line of every member, as written, where the build reads it as
    # text, not CSV, and the rows after it by position; None where a header
    # row, if any, is read as CSV
    header: str | None

    @model_validator(mode="after")
    def _header_with_its_fields(self) -> Self:
        # A header read as text says nothing of how wide the rows after it
        # are, so they are judged by the fields declared
        if self.header is not None and self.fields is None:
            msg = "a header read as written needs the fields every row after it has"
            raise ValueError(msg)
        return self

    @override
    def check(self, *, subject: RawSubject) -> Check:
        with subject.read() as stream:
            try:
                other = self._other_rows(stream=stream)
                passed = other == 0
                measured = measured_text(value=other)
            except NOT_ZIPPED_CSV as error:
                passed = False
                measured = f"not readable as CSV: {error}"
        return Check(
            validator=self.name,
            column_name=None,
            passed=passed,
            measured=measured,
            expected=self._expected(),
        )

    def _expected(self) -> str:
        if self.header is not None:
            return (
                "every member starts with its declared header, as written, and"
                f" every row after it has {self.fields} fields"
            )
        if self.fields is None:
            return "every row of every member has as many fields as its header"
        return f"every row of every member has {self.fields} fields"

    def _other_rows(self, *, stream: BinaryIO) -> int:
        with zipfile.ZipFile(stream) as archive:
            return sum(
                self._member_rows(archive=archive, info=info)
                for info in named_members(archive=archive, members=self.members)
            )

    def _member_rows(self, *, archive: zipfile.ZipFile, info: zipfile.ZipInfo) -> int:
        with archive.open(info) as member:
            # A first line other than the header declared is a row the build
            # does not read, so is counted with the rows of another width
            other_header = self.header is not None and not starts_with_header(
                stream=member, header=self.header
            )
            return int(other_header) + rows_of_another_width(
                stream=member, fields=self.fields
            )
