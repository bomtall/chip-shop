from datetime import datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fryer.core.clock import Clock
    from fryer.fetch.wait import Sleep


class Pacer:
    # Spaces the requests to each host, across every source that shares it

    def __init__(self, *, clock: Clock, sleep: Sleep) -> None:
        self._clock = clock
        self._sleep = sleep
        self._last: dict[str, datetime] = {}

    def wait(self, *, host: str, interval: timedelta) -> None:
        last = self._last.get(host)
        if last is not None:
            remaining = last + interval - self._clock.now()
            if remaining > timedelta(0):
                self._sleep(duration=remaining)
        self._last[host] = self._clock.now()
