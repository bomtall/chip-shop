from typing import TYPE_CHECKING

from fryer.fetch.errors import TransientError

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from fryer.core.clock import Clock
    from fryer.fetch.policy import Policy


def at_least(
    *, chunks: Iterable[bytes], url: str, policy: Policy, clock: Clock
) -> Iterator[bytes]:
    # The average since the body began, measured as each chunk arrives, so a
    # body that comes in bursts is judged on the whole. One that stops dead is
    # left to the timeout, as no chunk arrives to measure it by
    started = clock.now()
    received = 0
    for chunk in chunks:
        received += len(chunk)
        taken = clock.now() - started
        expected = policy.slowest * taken.total_seconds()
        if taken > policy.slow_after and received < expected:
            # Transient, as a stalled transfer usually is, so it is tried again
            # within the same attempts as any other failure
            raise TransientError(
                reason=(
                    f"{url} sent {received} bytes in {taken},"
                    f" fewer than {policy.slowest} a second"
                ),
                retry_after=None,
            )
        yield chunk
