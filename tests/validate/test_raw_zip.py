import pytest
from pydantic import ValidationError

from fryer.core.zip_members import Members
from fryer.validate.raw_zip import RawZipFieldCount, RawZipMembers
from fryer.validate.validator import Check, ValidatorName
from tests.core.zips import (
    OTHER_STREET,
    OUTCOMES,
    ROWS,
    STREET,
    deflated,
    misnamed,
    misplaced,
    too_new,
)
from tests.validate.raw_subjects import raw_subject_of

STREETS = Members(prefix="2024-05/", suffix="-street.csv")
ARCHIVE = deflated(members={STREET: ROWS, OTHER_STREET: ROWS, OUTCOMES: b"x\r\n"})
# Zips damaged so the standard library raises other than BadZipFile on them
DAMAGED = [
    pytest.param(too_new(data=ARCHIVE), "zip file version 8.2", id="too new"),
    pytest.param(misplaced(data=ARCHIVE), "starts before the zip does", id="misplaced"),
    pytest.param(misnamed(data=ARCHIVE), "invalid start byte", id="misnamed"),
]


def _members(*, data: bytes) -> Check:
    return RawZipMembers(members=STREETS).check(
        subject=raw_subject_of(data=data, previous_size=None)
    )


def _field_count(*, data: bytes, fields: int | None) -> Check:
    return RawZipFieldCount(members=STREETS, fields=fields, header=None).check(
        subject=raw_subject_of(data=data, previous_size=None)
    )


def _corrupted(*, data: bytes) -> bytes:
    # One byte of a member's compressed data changed, so it reads back wrong
    # while the zip around it stays whole
    start = data.index(STREET.encode()) + len(STREET)
    changed = bytearray(data)
    changed[start + 2] ^= 0xFF
    return bytes(changed)


def test_a_whole_zip_holding_its_members_passes() -> None:
    assert _members(data=ARCHIVE) == Check(
        validator=ValidatorName.RAW_ZIP_MEMBERS,
        column_name=None,
        passed=True,
        measured=f"2 members of {2 * len(ROWS)} bytes",
        expected=(
            "a whole zip whose members named 2024-05/...-street.csv are safely"
            " named and read back as written"
        ),
    )


@pytest.mark.parametrize(
    ("data", "found"),
    [
        pytest.param(ARCHIVE[: len(ARCHIVE) // 2], "File is not a zip file", id="cut"),
        pytest.param(b"", "File is not a zip file", id="empty"),
        pytest.param(
            deflated(members={OUTCOMES: ROWS}),
            "the zip holds no member named",
            id="without its members",
        ),
        pytest.param(
            deflated(members={STREET: ROWS, "2024-05/../up-street.csv": ROWS}),
            "which is not a safe name",
            id="an unsafe name",
        ),
        *DAMAGED,
    ],
)
def test_a_zip_that_does_not_hold_what_is_read_fails(data: bytes, found: str) -> None:
    check = _members(data=data)

    assert not check.passed
    assert check.measured is not None
    assert check.measured.startswith("not read: ")
    assert found in check.measured


def test_a_member_that_does_not_read_back_as_written_fails() -> None:
    check = _members(data=_corrupted(data=ARCHIVE))

    assert not check.passed
    assert check.measured is not None
    assert check.measured.startswith("not read: ")


def test_members_whose_rows_match_their_headers_pass() -> None:
    assert _field_count(data=ARCHIVE, fields=None) == Check(
        validator=ValidatorName.RAW_ZIP_FIELD_COUNT,
        column_name=None,
        passed=True,
        measured="0",
        expected="every row of every member has as many fields as its header",
    )


@pytest.mark.parametrize(
    ("rows", "other"),
    [
        pytest.param(b"id,place\r\n1\r\n", 1, id="a row cut short"),
        pytest.param(b"id,place\r\n1,Example Street,x\r\n2,y,z\r\n", 2, id="extra"),
    ],
)
def test_rows_of_another_width_fail(rows: bytes, other: int) -> None:
    check = _field_count(
        data=deflated(members={STREET: ROWS, OTHER_STREET: rows}), fields=None
    )

    assert not check.passed
    assert check.measured == str(other)


def test_members_with_no_header_row_are_judged_by_the_fields_declared() -> None:
    rows = b'"1","Example Street"\r\n"2","Sample Road"\r\n'

    assert _field_count(data=deflated(members={STREET: rows}), fields=2) == Check(
        validator=ValidatorName.RAW_ZIP_FIELD_COUNT,
        column_name=None,
        passed=True,
        measured="0",
        expected="every row of every member has 2 fields",
    )


@pytest.mark.parametrize(
    ("rows", "other"),
    [
        pytest.param(b'"1"\r\n"2","y"\r\n', 1, id="the first row cut short"),
        pytest.param(b'"1","x","z"\r\n"2","y","z"\r\n', 2, id="a field added"),
    ],
)
def test_members_with_no_header_row_of_another_width_fail(
    rows: bytes, other: int
) -> None:
    # Every row counts, the first too, as none of them is a header
    check = _field_count(data=deflated(members={STREET: rows}), fields=2)

    assert not check.passed
    assert check.measured == str(other)


def test_a_member_with_a_field_longer_than_the_csv_modules_limit_passes() -> None:
    # Long free text or a geometry; the build reads it, so it is no fault
    rows = b"id,place\r\n1," + b"x" * 200_000 + b"\r\n"

    assert _field_count(data=deflated(members={STREET: rows}), fields=None).passed


def test_a_member_with_a_byte_order_mark_is_read_as_the_build_reads_it() -> None:
    check = _field_count(
        data=deflated(members={STREET: b"\xef\xbb\xbf" + ROWS}), fields=None
    )

    assert check.passed


@pytest.mark.parametrize(
    ("data", "found"),
    [
        pytest.param(
            deflated(members={STREET: b"id,place\r\n1,Exampl\xe9 Street\r\n"}),
            "'utf-8' codec can't decode",
            id="not utf-8",
        ),
        pytest.param(
            deflated(members={STREET: b'id,place\r\n1,"Example Street\r\n'}),
            "unexpected end of data",
            id="a quote left open",
        ),
        pytest.param(b"", "File is not a zip file", id="not a zip"),
        *DAMAGED,
    ],
)
def test_members_that_are_not_csv_fail(data: bytes, found: str) -> None:
    check = _field_count(data=data, fields=None)

    assert not check.passed
    assert check.measured is not None
    assert check.measured.startswith("not readable as CSV: ")
    assert found in check.measured


# A member whose header leaves a label holding commas unquoted, as BIS's debt
# securities statistics write theirs: read as CSV, it is four fields wide over
# rows of three
UNQUOTED = "ID,STO:Stocks, Transactions,PLACE"
UNQUOTED_ROWS = b'1,"F: Flows, net",Example Street\n2,LE: Stocks,Sample Road\n'


def _header_count(*, rows: bytes) -> Check:
    return RawZipFieldCount(members=STREETS, fields=3, header=UNQUOTED).check(
        subject=raw_subject_of(
            data=deflated(members={STREET: rows, OTHER_STREET: rows}),
            previous_size=None,
        )
    )


def test_members_that_start_with_their_header_as_written_are_judged_after_it() -> None:
    assert _header_count(rows=f"{UNQUOTED}\n".encode() + UNQUOTED_ROWS) == Check(
        validator=ValidatorName.RAW_ZIP_FIELD_COUNT,
        column_name=None,
        passed=True,
        measured="0",
        expected=(
            "every member starts with its declared header, as written, and every"
            " row after it has 3 fields"
        ),
    )


@pytest.mark.parametrize(
    ("rows", "other"),
    [
        pytest.param(
            b'ID,"STO:Stocks, Transactions",PLACE\n' + UNQUOTED_ROWS,
            2,
            id="the header quoted",
        ),
        pytest.param(
            b"PLACE,STO:Stocks, Transactions,ID\n" + UNQUOTED_ROWS,
            2,
            id="two columns in each other's place",
        ),
        pytest.param(
            f"{UNQUOTED}\n".encode() + UNQUOTED_ROWS + b"3,LE: Stocks\n",
            2,
            id="a row cut short",
        ),
    ],
)
def test_a_header_written_otherwise_or_a_row_of_another_width_fails(
    rows: bytes, other: int
) -> None:
    # Counted in each of the two members
    check = _header_count(rows=rows)

    assert not check.passed
    assert check.measured == str(other)


def test_a_header_read_as_written_needs_the_fields_after_it() -> None:
    with pytest.raises(ValidationError) as raised:
        RawZipFieldCount(members=STREETS, fields=None, header=UNQUOTED)

    assert "a header read as written needs the fields every row after it has" in (
        str(raised.value)
    )
