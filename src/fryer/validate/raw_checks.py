import math
from fractions import Fraction
from typing import override

from pydantic import Field

from fryer.validate.csv_rows import NOT_CSV, rows_of_another_width
from fryer.validate.raw import RawSubject, RawValidator
from fryer.validate.validator import Check, ValidatorName, measured_text

# Enough of the start of a file to see what it is
_OPENING = 1024
# A text file may begin with a byte order mark, and a page with blank lines
_BOM = b"\xef\xbb\xbf"
_HTML = (b"<!doctype html", b"<html")


class RawNotEmpty(RawValidator):
    name = ValidatorName.RAW_NOT_EMPTY

    @override
    def check(self, *, subject: RawSubject) -> Check:
        return Check(
            validator=self.name,
            column_name=None,
            passed=subject.size > 0,
            measured=measured_text(value=subject.size),
            expected="more than 0 bytes",
        )


class RawNotHtml(RawValidator):
    # A server may answer with an error page under the type it was asked for,
    # which the fetch's check of the type lets through
    name = ValidatorName.RAW_NOT_HTML

    @override
    def check(self, *, subject: RawSubject) -> Check:
        with subject.read() as stream:
            opening = stream.read(_OPENING)
        page = opening.removeprefix(_BOM).lstrip().lower().startswith(_HTML)
        return Check(
            validator=self.name,
            column_name=None,
            passed=not page,
            measured="an HTML page" if page else "not an HTML page",
            expected="not an HTML page, as an error page is",
        )


class RawSizeChange(RawValidator):
    # Only a shrink is judged: a file of the current period grows through it,
    # while a cut-off download or a stub is smaller than what it replaces
    name = ValidatorName.RAW_SIZE_CHANGE

    # The share of the previous size a download may be smaller by
    max_shrink: float = Field(ge=0, le=1)

    @override
    def check(self, *, subject: RawSubject) -> Check:
        previous = subject.previous_size
        if previous is None:
            passed = True
            expected = "size judged once a previous fetch is published"
        else:
            # As the decimal written, so a shrink of exactly max_shrink passes:
            # in floats, 1 - 0.7 is a little over 0.3, and 0.3 of 10 rounds up
            # to 4 bytes
            least = math.ceil(previous * (1 - Fraction(str(self.max_shrink))))
            passed = subject.size >= least
            expected = (
                f"at least {measured_text(value=least)} bytes, smaller by at most"
                f" {measured_text(value=self.max_shrink)} of the"
                f" {measured_text(value=previous)} published"
            )
        return Check(
            validator=self.name,
            column_name=None,
            passed=passed,
            measured=measured_text(value=subject.size),
            expected=expected,
        )


class RawFieldCount(RawValidator):
    # A file the build reads by position must have every declared field in
    # every row, or the build would fail on it, or read a field as another.
    # One whose columns are not declared, as a time series of a column per
    # series is not, must have every row as wide as its first
    name = ValidatorName.RAW_FIELD_COUNT

    # The fields every row has, the declared columns; None where the first
    # row says
    fields: int | None = Field(ge=1)

    @override
    def check(self, *, subject: RawSubject) -> Check:
        try:
            with subject.read() as stream:
                other = rows_of_another_width(stream=stream, fields=self.fields)
        except NOT_CSV as error:
            return self._judged(passed=False, measured=f"not readable as CSV: {error}")
        return self._judged(passed=other == 0, measured=measured_text(value=other))

    def _judged(self, *, passed: bool, measured: str) -> Check:
        return Check(
            validator=self.name,
            column_name=None,
            passed=passed,
            measured=measured,
            expected=(
                "every row has as many fields as the first"
                if self.fields is None
                else f"every row has {self.fields} fields"
            ),
        )
