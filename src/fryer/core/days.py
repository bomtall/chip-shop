from datetime import date


def day_of(*, text: str) -> date | None:
    # The day the text names, written as ISO 8601 writes one, YYYY-MM-DD, or
    # None for any other text: a round trip refuses what fromisoformat() lets
    # through, such as 20250701 or 2025-W27-2
    try:
        day = date.fromisoformat(text)
    except ValueError:
        return None
    return day if day.isoformat() == text else None
