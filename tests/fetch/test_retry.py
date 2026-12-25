from datetime import timedelta

import httpx
import pytest

from fryer.fetch.errors import FetchError, TransientError
from fryer.fetch.policy import POLITE
from fryer.fetch.retry import transient_status, with_retries
from tests.fetch.local import sleeper

URL = "https://files.example.test/a.csv"


class Flaky:
    # Fails with each error given, then succeeds

    def __init__(self, *, errors: list[Exception]) -> None:
        self.errors = errors
        self.calls = 0

    def __call__(self) -> str:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return "done"


def _busy(*, retry_after: timedelta | None) -> TransientError:
    return TransientError(reason="busy", retry_after=retry_after)


def test_a_success_is_not_retried() -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[])

    assert with_retries(attempt=attempt, policy=POLITE, sleep=sleep) == "done"
    assert attempt.calls == 1
    assert sleep.waits == []


@pytest.mark.parametrize(
    "error",
    [
        _busy(retry_after=None),
        httpx.ConnectError("refused"),
        httpx.ReadTimeout("slow"),
        httpx.RemoteProtocolError("broke off"),
    ],
    ids=["a busy answer", "no connection", "a timeout", "a broken body"],
)
def test_a_transient_failure_is_retried_after_a_wait(error: Exception) -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[error])

    assert with_retries(attempt=attempt, policy=POLITE, sleep=sleep) == "done"
    assert attempt.calls == 1 + len(sleep.waits)
    assert sleep.waits == [POLITE.first_wait]


def test_the_wait_doubles_and_then_it_gives_up() -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[_busy(retry_after=None) for _ in range(POLITE.attempts)])

    with pytest.raises(FetchError) as raised:
        with_retries(attempt=attempt, policy=POLITE, sleep=sleep)

    assert "gave up after 4 attempts: busy" in str(raised.value)
    assert attempt.calls == POLITE.attempts
    assert sleep.waits == [timedelta(seconds=s) for s in (5, 10, 20)]


def test_the_wait_stops_growing_at_the_longest() -> None:
    sleep = sleeper()
    policy = POLITE.model_copy(update={"attempts": 7})
    attempt = Flaky(errors=[_busy(retry_after=None) for _ in range(6)])

    with_retries(attempt=attempt, policy=policy, sleep=sleep)

    assert sleep.waits == [timedelta(seconds=s) for s in (5, 10, 20, 40, 80, 120)]


def test_a_longer_wait_the_source_asks_for_is_kept() -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[_busy(retry_after=timedelta(seconds=30))])

    with_retries(attempt=attempt, policy=POLITE, sleep=sleep)

    assert sleep.waits == [timedelta(seconds=30)]


def test_a_shorter_wait_the_source_asks_for_is_not() -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[_busy(retry_after=timedelta(seconds=1))])

    with_retries(attempt=attempt, policy=POLITE, sleep=sleep)

    assert sleep.waits == [POLITE.first_wait]


def test_a_source_that_asks_for_too_long_is_given_up_on() -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[_busy(retry_after=timedelta(hours=1))])

    with pytest.raises(FetchError) as raised:
        with_retries(attempt=attempt, policy=POLITE, sleep=sleep)

    assert "asked to wait 1:00:00, longer than the policy allows" in str(raised.value)
    assert attempt.calls == 1
    assert sleep.waits == []


def test_any_other_failure_is_not_retried() -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[FetchError("refused")])

    with pytest.raises(FetchError) as raised:
        with_retries(attempt=attempt, policy=POLITE, sleep=sleep)

    assert str(raised.value) == "refused"
    assert attempt.calls == 1


@pytest.mark.parametrize(
    "error",
    [
        httpx.UnsupportedProtocol("ftp"),
        httpx.LocalProtocolError("bad header"),
        httpx.DecodingError("not gzip"),
    ],
    ids=["a scheme httpx cannot send", "a request httpx cannot make", "a bad body"],
)
def test_any_other_failure_of_a_request_is_a_fetch_error(error: Exception) -> None:
    sleep = sleeper()
    attempt = Flaky(errors=[error])

    with pytest.raises(FetchError) as raised:
        with_retries(attempt=attempt, policy=POLITE, sleep=sleep)

    assert f"the request failed: {error}" in str(raised.value)
    assert raised.value.__cause__ is error
    assert attempt.calls == 1
    assert sleep.waits == []


def _response(*, status: int, headers: dict[bytes, bytes]) -> httpx.Response:
    return httpx.Response(status, headers=headers, request=httpx.Request("GET", URL))


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503, 504])
def test_a_busy_or_failing_server_is_transient(status: int) -> None:
    with pytest.raises(TransientError) as raised:
        transient_status(response=_response(status=status, headers={}), url=URL)

    assert f"{URL} answered {status}" in str(raised.value)
    assert raised.value.retry_after is None


@pytest.mark.parametrize("status", [200, 301, 400, 403, 404, 501])
def test_any_other_answer_is_not(status: int) -> None:
    transient_status(response=_response(status=status, headers={}), url=URL)


@pytest.mark.parametrize(
    ("value", "retry_after"),
    [
        (b"30", timedelta(seconds=30)),
        (b"Fri, 30 Oct 2026 09:00:00 GMT", None),
        (b"-1", None),
        ("²".encode("latin-1"), None),
        (b"9" * 20, timedelta.max - timedelta(microseconds=999999)),
    ],
    ids=[
        "seconds",
        "a date",
        "negative",
        "a digit that is not ascii",
        "more than a timedelta holds",
    ],
)
def test_a_retry_after_is_read_in_seconds(
    value: bytes, retry_after: timedelta | None
) -> None:
    with pytest.raises(TransientError) as raised:
        transient_status(
            response=_response(status=503, headers={b"retry-after": value}), url=URL
        )

    assert raised.value.retry_after == retry_after
