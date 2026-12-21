from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import timedelta


class FetchError(Exception):
    # Nothing was fetched, and nothing a fetch would store was left behind
    pass


class TransientError(Exception):
    # A failure that may pass if tried again later, such as a busy server

    def __init__(self, *, reason: str, retry_after: timedelta | None) -> None:
        super().__init__(reason)
        # What the source asked for, where it said how long to wait
        self.retry_after = retry_after
