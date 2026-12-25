from datetime import timedelta
from typing import TYPE_CHECKING

import httpx

from fryer.fetch.errors import FetchError, TransientError

if TYPE_CHECKING:
    from collections.abc import Callable

    from fryer.fetch.policy import Policy
    from fryer.fetch.wait import Sleep

# Worth asking again: the request timed out, or the server was busy or failing.
# Any other answer would be the same next time
TRANSIENT_STATUSES = frozenset(
    {
        httpx.codes.REQUEST_TIMEOUT,
        httpx.codes.TOO_MANY_REQUESTS,
        httpx.codes.INTERNAL_SERVER_ERROR,
        httpx.codes.BAD_GATEWAY,
        httpx.codes.SERVICE_UNAVAILABLE,
        httpx.codes.GATEWAY_TIMEOUT,
    }
)
# Every whole second a timedelta can hold; a Retry-After past it still means
# longer than any policy waits
MOST_SECONDS = timedelta.max // timedelta(seconds=1)
# A connection that failed or broke off, including part way through a body
TRANSIENT_ERRORS = (
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.RemoteProtocolError,
)


def transient_status(*, response: httpx.Response, url: str) -> None:
    # url is the response's as it may be shown, as a failure given up on is
    # stored with the step
    if response.status_code in TRANSIENT_STATUSES:
        raise TransientError(
            reason=f"{url} answered {response.status_code}",
            retry_after=_retry_after(value=response.headers.get("retry-after", "")),
        )


def with_retries[T](*, attempt: Callable[[], T], policy: Policy, sleep: Sleep) -> T:
    failures = 0
    while True:
        try:
            return attempt()
        except (TransientError, *TRANSIENT_ERRORS) as error:
            failures += 1
            pause = _pause(policy=policy, failures=failures, error=error)
            if failures == policy.attempts:
                msg = f"gave up after {failures} attempts: {error}"
                raise FetchError(msg) from error
            if pause > policy.longest_wait:
                msg = f"asked to wait {pause}, longer than the policy allows: {error}"
                raise FetchError(msg) from error
            sleep(duration=pause)
        except httpx.HTTPError as error:
            # Any other failure of the request, such as a scheme httpx cannot
            # send, would be the same next time, and is the source's, not fryer's
            msg = f"the request failed: {error}"
            raise FetchError(msg) from error


def _pause(*, policy: Policy, failures: int, error: Exception) -> timedelta:
    backoff = policy.wait(failures=failures)
    asked = error.retry_after if isinstance(error, TransientError) else None
    return backoff if asked is None else max(backoff, asked)


def _retry_after(*, value: str) -> timedelta | None:
    # Only the form in seconds; a date would need the server's clock to agree
    # with ours, so it is left to the backoff
    if value.isascii() and value.isdigit():
        return timedelta(seconds=min(int(value), MOST_SECONDS))
    return None
