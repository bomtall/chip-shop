import pytest
from pydantic import ValidationError

from fryer.validate.raw_checks import (
    RawFieldCount,
    RawNotEmpty,
    RawNotHtml,
    RawSizeChange,
)
from fryer.validate.validator import Check, ValidatorName
from tests.validate.raw_subjects import raw_subject_of

# Two synthetic rows of three fields, every field quoted
ROWS = b'"a","1","x"\n"b","2","y"\n'
ERROR_PAGE = b"<!DOCTYPE html><html><body>Service Unavailable</body></html>"


def test_a_file_with_bytes_is_not_empty() -> None:
    assert RawNotEmpty().check(
        subject=raw_subject_of(data=ROWS, previous_size=None)
    ) == Check(
        validator=ValidatorName.RAW_NOT_EMPTY,
        column_name=None,
        passed=True,
        measured=str(len(ROWS)),
        expected="more than 0 bytes",
    )


def test_an_empty_file_fails() -> None:
    check = RawNotEmpty().check(subject=raw_subject_of(data=b"", previous_size=None))

    assert not check.passed
    assert check.measured == "0"


def test_a_csv_is_not_an_html_page() -> None:
    assert RawNotHtml().check(
        subject=raw_subject_of(data=ROWS, previous_size=None)
    ) == Check(
        validator=ValidatorName.RAW_NOT_HTML,
        column_name=None,
        passed=True,
        measured="not an HTML page",
        expected="not an HTML page, as an error page is",
    )


@pytest.mark.parametrize(
    "page",
    [
        ERROR_PAGE,
        b"<html><body>Not Found</body></html>",
        b"\xef\xbb\xbf\r\n  <!doctype HTML>\n<html></html>",
    ],
    ids=["doctype", "html", "after a byte order mark and blank lines"],
)
def test_an_html_page_fails(page: bytes) -> None:
    check = RawNotHtml().check(subject=raw_subject_of(data=page, previous_size=None))

    assert not check.passed
    assert check.measured == "an HTML page"


def test_html_further_in_is_data() -> None:
    # A field may hold markup; only a file that opens as a page is one
    data = b'"a","<html>","x"\n'

    assert (
        RawNotHtml().check(subject=raw_subject_of(data=data, previous_size=None)).passed
    )


def test_an_empty_file_is_not_an_html_page() -> None:
    assert (
        RawNotHtml().check(subject=raw_subject_of(data=b"", previous_size=None)).passed
    )


def test_size_is_judged_once_a_previous_fetch_is_published() -> None:
    check = RawSizeChange(max_shrink=0.5).check(
        subject=raw_subject_of(data=b"a", previous_size=None)
    )

    assert check == Check(
        validator=ValidatorName.RAW_SIZE_CHANGE,
        column_name=None,
        passed=True,
        measured="1",
        expected="size judged once a previous fetch is published",
    )


@pytest.mark.parametrize(
    ("size", "passed"),
    [(4, False), (5, True), (10, True), (1_000, True)],
    ids=["below half", "half, included", "the same", "grown"],
)
def test_only_a_shrink_past_the_share_fails(*, size: int, passed: bool) -> None:
    subject = raw_subject_of(data=b"a" * size, previous_size=10)

    check = RawSizeChange(max_shrink=0.5).check(subject=subject)

    assert check.passed is passed
    assert check.measured == str(size)
    assert check.expected == (
        "at least 5 bytes, smaller by at most 0.5 of the 10 published"
    )


def test_the_least_size_is_rounded_up_to_a_whole_byte() -> None:
    # 0.5 of 9 is 4.5, which no file is; 4 bytes would be smaller by more
    subject = raw_subject_of(data=b"a" * 4, previous_size=9)

    check = RawSizeChange(max_shrink=0.5).check(subject=subject)

    assert not check.passed
    assert "at least 5 bytes" in check.expected


@pytest.mark.parametrize(
    ("max_shrink", "previous", "least"),
    [(0.7, 10, 3), (0.1, 10, 9), (0.3, 1_000, 700)],
    ids=["0.7 of 10", "0.1 of 10", "0.3 of 1000"],
)
def test_a_shrink_of_exactly_the_share_passes(
    *, max_shrink: float, previous: int, least: int
) -> None:
    # In floats 1 - 0.7 is a little over 0.3, which would ask for a byte more
    subject = raw_subject_of(data=b"a" * least, previous_size=previous)

    check = RawSizeChange(max_shrink=max_shrink).check(subject=subject)

    assert check.passed
    assert f"at least {least} bytes" in check.expected


def test_no_shrink_allows_none() -> None:
    subject = raw_subject_of(data=b"a" * 9, previous_size=10)

    assert not RawSizeChange(max_shrink=0).check(subject=subject).passed


@pytest.mark.parametrize("max_shrink", [-0.1, 1.1])
def test_a_shrink_is_a_share(max_shrink: float) -> None:
    with pytest.raises(ValidationError) as raised:
        RawSizeChange(max_shrink=max_shrink)

    assert "max_shrink" in str(raised.value)


def test_rows_of_the_declared_width_pass() -> None:
    assert RawFieldCount(fields=3).check(
        subject=raw_subject_of(data=ROWS, previous_size=None)
    ) == Check(
        validator=ValidatorName.RAW_FIELD_COUNT,
        column_name=None,
        passed=True,
        measured="0",
        expected="every row has 3 fields",
    )


def test_a_quoted_comma_or_line_break_is_inside_its_field() -> None:
    data = b'"a, b","1","x\r\ny"\r\n"c","2","z"\r\n'

    assert (
        RawFieldCount(fields=3)
        .check(subject=raw_subject_of(data=data, previous_size=None))
        .passed
    )


def test_a_byte_order_mark_is_not_part_of_the_first_field() -> None:
    # Left in, it would stop the first field's opening quote being read as one
    data = b'\xef\xbb\xbf"a, b","1","x"\r\n"c","2","z"\r\n'

    assert (
        RawFieldCount(fields=3)
        .check(subject=raw_subject_of(data=data, previous_size=None))
        .passed
    )


@pytest.mark.parametrize(
    "row",
    [b'"c","3"\n', b'"c","3","z","extra"\n', b"\n"],
    ids=["short", "long", "blank"],
)
def test_a_row_of_another_width_fails(row: bytes) -> None:
    check = RawFieldCount(fields=3).check(
        subject=raw_subject_of(data=ROWS + row, previous_size=None)
    )

    assert not check.passed
    assert check.measured == "1"


def test_every_row_of_another_width_counts() -> None:
    data = ROWS + b'"c"\n"d"\n'

    assert RawFieldCount(fields=3).check(
        subject=raw_subject_of(data=data, previous_size=None)
    ).measured == ("2")


def test_a_field_longer_than_the_csv_modules_limit_is_one_field() -> None:
    # Long free text or a geometry; the build reads it, so it is no fault
    data = b'"a","' + b"x" * 200_000 + b'","z"\n'

    check = RawFieldCount(fields=3).check(
        subject=raw_subject_of(data=data, previous_size=None)
    )

    assert check.passed


def test_an_html_page_is_not_rows_of_the_declared_width() -> None:
    check = RawFieldCount(fields=16).check(
        subject=raw_subject_of(data=ERROR_PAGE, previous_size=None)
    )

    assert not check.passed


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        (b'"a","1","x\n', "unexpected end of data"),
        (b'"a"b,"1","x"\n', "',' expected after '\"'"),
        (b'"a","\xff","x"\n', "can't decode byte 0xff"),
    ],
    ids=["a quote left open", "text after a quote", "not UTF-8"],
)
def test_a_file_that_is_not_csv_fails(*, data: bytes, reason: str) -> None:
    check = RawFieldCount(fields=3).check(
        subject=raw_subject_of(data=data, previous_size=None)
    )

    assert not check.passed
    assert check.measured is not None
    assert check.measured.startswith("not readable as CSV: ")
    assert reason in check.measured


def test_a_row_has_a_field() -> None:
    with pytest.raises(ValidationError) as raised:
        RawFieldCount(fields=0)

    assert "fields" in str(raised.value)


def test_rows_as_wide_as_the_first_pass_where_no_width_is_declared() -> None:
    # A column per series, as many as a release has
    data = b'"Title","a","b","c"\n"CDID","0A","0B","0C"\n'

    assert RawFieldCount(fields=None).check(
        subject=raw_subject_of(data=data, previous_size=None)
    ) == Check(
        validator=ValidatorName.RAW_FIELD_COUNT,
        column_name=None,
        passed=True,
        measured="0",
        expected="every row has as many fields as the first",
    )


@pytest.mark.parametrize(
    "row",
    [b'"c","3"\n', b'"c","3","z","extra"\n', b"\n"],
    ids=["short", "long", "blank"],
)
def test_a_row_not_as_wide_as_the_first_fails(row: bytes) -> None:
    check = RawFieldCount(fields=None).check(
        subject=raw_subject_of(data=ROWS + row, previous_size=None)
    )

    assert not check.passed
    assert check.measured == "1"


def test_a_file_judged_by_its_first_row_must_still_be_csv() -> None:
    check = RawFieldCount(fields=None).check(
        subject=raw_subject_of(data=b'"a","1"\n"b","2\n', previous_size=None)
    )

    assert not check.passed
    assert check.measured is not None
    assert "unexpected end of data" in check.measured
