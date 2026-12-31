from typing import TYPE_CHECKING, ClassVar

from pydantic import Field

from fryer.core.period import KeyFormatError, Step, first_day, key_of, period_on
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
# older file without a word, and nor is one older than the key's last fetch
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
    # as a HEAD of any file does. No month before the one the key was last
    # fetched for is asked: its file answering 404 too fails, as a file
    # withdrawn is not followed back to the release before it
    now = period_on(step=Step.MONTH, day=client.clock.now().date())
    months = [
        key_of(step=Step.MONTH, period=now - back)
        for back in range(wanted.months_back + 1)
    ]
    last = _fetched_month(located=located, wanted=wanted)
    for month in months:
        if last is not None and month < last:
            msg = (
                f"{located.url} holds no file named {wanted.prefix}<month>"
                f"{wanted.suffix} for any month from {months[0]} back to {last},"
                f" the month of {located.fetched}, which the key was last fetched"
                " from: no older file is taken for the newest"
            )
            raise FetchError(msg)
        url = f"{located.url}{wanted.prefix}{month}{wanted.suffix}"
        probed = client.probe_if_present(url=url, source=source)
        if probed is not None:
            return probed
    msg = (
        f"{located.url} holds no file named {wanted.prefix}<month>{wanted.suffix}"
        f" for any month from {months[0]} back to {months[-1]}: each answered 404"
    )
    raise FetchError(msg)


def _fetched_month(*, located: Located, wanted: WantedMonth) -> str | None:
    # The month of the file the key was last fetched from, written as a month's
    # key is, which sorts as the months do; None for a key never fetched, or
    # last fetched from a file this source does not name so, as before its
    # declaration moved it
    start = f"{located.url}{wanted.prefix}"
    fetched = located.fetched
    if fetched is None or not fetched.startswith(start):
        return None
    month = fetched.removeprefix(start).removesuffix(wanted.suffix)
    try:
        first_day(step=Step.MONTH, key=month)
    except KeyFormatError:
        return None
    return month
