from datetime import timedelta
from typing import Self

from pydantic import Field, model_validator

from fryer.core.backoff import Backoff, Positive


class Policy(Backoff):
    # How hard a fetch tries, and how gently: every request, robots.txt and each
    # redirect included, is paced and retried by these. The wait after each
    # transient failure is the backoff's, and a source asking to be left longer
    # than its longest_wait is given up on for the run, not waited for
    attempts: int = Field(ge=1)
    # Between the starts of two requests to one host
    interval: Positive
    # A longer interval for each host that refused requests interval apart, by
    # its name as a url's host is read. Kept here and not in a source, so it
    # holds for every source and pattern that reaches the host; a crawl delay
    # can still lengthen it, never shorten it. At most longest_wait, as a crawl
    # delay longer than that gives up on the host instead of waiting
    slower: dict[str, timedelta]
    # For each step of a request, such as one read, not for a whole download
    timeout: Positive
    # A body that averages fewer bytes a second than this, once it has taken
    # longer than slow_after, is broken off and tried again: a trickle that
    # never quite stops would otherwise outlast every timeout
    slowest: int = Field(gt=0)
    slow_after: Positive
    # The most bytes one body may be, so a host that sends without end, or a
    # redirect to the wrong file, cannot fill the disk it is written to
    largest: int = Field(gt=0)

    @model_validator(mode="after")
    def _slower_is_longer(self) -> Self:
        for host, interval in self.slower.items():
            if not self.interval < interval <= self.longest_wait:
                msg = (
                    f"slower's interval for {host} must be longer than interval"
                    " and no longer than longest_wait"
                )
                raise ValueError(msg)
        return self

    def interval_for(self, *, host: str) -> timedelta:
        return self.slower.get(host, self.interval)


# A nightly batch can afford to wait, and a public server should not notice it:
# three retries over 35 seconds, one request a second to each host but the
# ONS's, and a download started again if it averages under 10 kB a second past
# its first minute. The ONS's site answered the seventh of fryer's requests a
# second apart with a 429, and none of 21 sent two seconds apart. No file is
# larger than 32 GiB: the largest a source serves today, a month's police crime
# archive, is about 1.6 GB
POLITE = Policy(
    attempts=4,
    first_wait=timedelta(seconds=5),
    longest_wait=timedelta(minutes=2),
    interval=timedelta(seconds=1),
    slower={"www.ons.gov.uk": timedelta(seconds=2)},
    timeout=timedelta(minutes=1),
    slowest=10_000,
    slow_after=timedelta(minutes=1),
    largest=32 * 2**30,
)
