from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def last_modified(*, value: str | None) -> datetime | None:
    # Kept to compare with the next probe, so one that cannot be read is as
    # good as none, and is no reason to refuse the bytes
    if value is None:
        return None
    try:
        parsed = parsedate_to_datetime(value)
        # An HTTP date is always GMT; one written -0000 parses without a zone.
        # One with an offset at the ends of the calendar has no time in UTC
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    except TypeError, ValueError, OverflowError:
        return None


def media_type(*, value: str | None) -> str:
    # The type without its parameters, such as text/csv from text/csv; charset=utf-8
    return (value or "").partition(";")[0].strip().lower()


def size(*, value: str | None) -> int | None:
    # A Content-Length that is not a whole number of bytes says nothing, so it
    # is as good as none
    if value is None or not value.isascii() or not value.isdigit():
        return None
    return int(value)
