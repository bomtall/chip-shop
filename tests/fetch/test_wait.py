from datetime import timedelta

from fryer.fetch.wait import system_sleep


def test_the_system_sleep_returns_after_no_wait() -> None:
    system_sleep(duration=timedelta(0))
