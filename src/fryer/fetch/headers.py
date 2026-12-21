from datetime import UTC, datetime
from email.utils import parsedate_to_datetime


def last_modified(*, value: str | None) -> datetime | None:
    # Kept to compare with the next probe, so one that cannot be read is as
    # good as none, and is no reason to refuse the bytes
    if value is None:
        return None
    try:
        parsed = parsedate_to_datetime(value)
    except TypeError, ValueError:
        return None
    # An HTTP date is always GMT; one written -0000 parses without a zone
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def media_type(*, value: str | None) -> str:
    # The type without its parameters, such as text/csv from text/csv; charset=utf-8
    return (value or "").partition(";")[0].strip().lower()
