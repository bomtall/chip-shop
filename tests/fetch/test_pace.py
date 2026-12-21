from datetime import timedelta

from fryer.fetch.pace import Pacer
from tests.fetch.local import sleeper

SECOND = timedelta(seconds=1)


def test_the_first_request_to_a_host_does_not_wait() -> None:
    sleep = sleeper()
    pacer = Pacer(clock=sleep.clock, sleep=sleep)

    pacer.wait(host="files.example.test", interval=SECOND)

    assert sleep.waits == []


def test_a_second_request_to_a_host_waits_out_the_interval() -> None:
    sleep = sleeper()
    pacer = Pacer(clock=sleep.clock, sleep=sleep)

    pacer.wait(host="files.example.test", interval=SECOND)
    sleep.clock.advance(by=timedelta(milliseconds=300))
    pacer.wait(host="files.example.test", interval=SECOND)

    assert sleep.waits == [timedelta(milliseconds=700)]


def test_a_request_after_the_interval_does_not_wait() -> None:
    sleep = sleeper()
    pacer = Pacer(clock=sleep.clock, sleep=sleep)

    pacer.wait(host="files.example.test", interval=SECOND)
    sleep.clock.advance(by=SECOND)
    pacer.wait(host="files.example.test", interval=SECOND)

    assert sleep.waits == []


def test_each_host_is_paced_on_its_own() -> None:
    sleep = sleeper()
    pacer = Pacer(clock=sleep.clock, sleep=sleep)

    pacer.wait(host="files.example.test", interval=SECOND)
    pacer.wait(host="mirror.example.test", interval=SECOND)
    pacer.wait(host="files.example.test", interval=SECOND)

    assert sleep.waits == [SECOND]
