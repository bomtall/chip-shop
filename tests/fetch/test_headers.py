from datetime import UTC, datetime

import pytest

from fryer.fetch.headers import last_modified, media_type, size

WHEN = datetime(2026, 10, 30, 9, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    "value",
    [
        "Fri, 30 Oct 2026 09:00:00 GMT",
        "Fri, 30 Oct 2026 09:00:00 -0000",
        "Fri, 30 Oct 2026 10:00:00 +0100",
    ],
    ids=["GMT", "no zone", "an offset"],
)
def test_a_last_modified_date_is_read_as_utc(value: str) -> None:
    read = last_modified(value=value)

    assert read == WHEN
    assert read is not None
    assert read.tzinfo is UTC


@pytest.mark.parametrize(
    "value",
    [None, "", "yesterday", "Fri, 31 Dec 9999 23:59:59 -0100"],
    ids=["none", "empty", "garbled", "past the end of the calendar in UTC"],
)
def test_a_last_modified_that_cannot_be_read_is_none(value: str | None) -> None:
    assert last_modified(value=value) is None


@pytest.mark.parametrize(
    ("value", "read"),
    [
        ("text/csv", "text/csv"),
        ("Text/CSV; charset=utf-8", "text/csv"),
        (None, ""),
    ],
    ids=["bare", "with a parameter", "none"],
)
def test_a_media_type_is_read_without_its_parameters(
    value: str | None, read: str
) -> None:
    assert media_type(value=value) == read


def test_a_content_length_is_a_size_in_bytes() -> None:
    megabyte = 1_048_576

    assert size(value=str(megabyte)) == megabyte


@pytest.mark.parametrize(
    "value",
    [None, "", "-1", "12.5", "\u0661\u0662"],
    ids=["none", "empty", "negative", "fractional", "not ascii digits"],
)
def test_a_content_length_that_is_not_a_whole_size_is_none(value: str | None) -> None:
    assert size(value=value) is None
