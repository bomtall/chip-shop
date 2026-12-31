from typing import TYPE_CHECKING, ClassVar

from pydantic import Field

from fryer.core.period import Step, key_of, period_on
from fryer.fetch.errors import FetchError
from fryer.fetch.named_file import Wanted, wanted_of

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

# The parameter this pattern reads beside named_file's: how many months before
# the clock's the newest file may be named for, as a source publishes a
# month's figures some weeks after it ends. A file named for none of them
# fails, so a source that stops, or names its file anew, is not read from an
# older file without a word
MONTHS_BACK = "months_back"


class WantedMonth(Wanted):
    # As Wanted, the month written between how the name starts and ends as a
    # month's key is, 2026-10, and how late the newest may be
    SAYS: ClassVar[str] = (
        "the type its file is served as, how the file's name starts and ends"
        " either side of its month, written as 2026-10, and how many months"
        " before the clock's the newest may be named for, a whole number"
    )
    months_back: int = Field(alias=MONTHS_BACK, ge=0, strict=True)


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # The newest month's file, found as the probe finds it, then fetched as
    # one file, so what is kept is that file, at its own url
    wanted = wanted_of(source=source, model=WantedMonth)
    newest = _newest(client=client, source=source, located=located, wanted=wanted)
    return client.download(
        url=newest.url,
        source=source,
        media_types=frozenset({wanted.media_type}),
        into=into,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # What a HEAD of the newest month's file says, its url among it, so a
    # month published since the key was fetched is another file, and the key
    # is fetched again whole
    wanted = wanted_of(source=source, model=WantedMonth)
    return _newest(client=client, source=source, located=located, wanted=wanted)


def _newest(
    *, client: HttpClient, source: Source, located: Located, wanted: WantedMonth
) -> Probed:
    # Each month's file in the folder at the source's url asked after with a
    # HEAD, from the clock's month back, until one is there. A month not yet
    # published answers 404; any other answer that is no file fails the probe,
    # as a HEAD of any file does
    now = period_on(step=Step.MONTH, day=client.clock.now().date())
    months = [
        key_of(step=Step.MONTH, period=now - back)
        for back in range(wanted.months_back + 1)
    ]
    for month in months:
        url = f"{located.url}{wanted.prefix}{month}{wanted.suffix}"
        probed = client.probe_if_present(url=url, source=source)
        if probed is not None:
            return probed
    msg = (
        f"{located.url} holds no file named {wanted.prefix}<month>{wanted.suffix}"
        f" for any month from {months[0]} back to {months[-1]}: each answered 404"
    )
    raise FetchError(msg)
