import time
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from datetime import timedelta


class Sleep(Protocol):
    # The one way a fetch waits, so a test can move a frozen clock instead

    def __call__(self, *, duration: timedelta) -> None: ...


def system_sleep(*, duration: timedelta) -> None:
    time.sleep(duration.total_seconds())
