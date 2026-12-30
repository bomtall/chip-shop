from dataclasses import dataclass
from itertools import pairwise
from operator import attrgetter
from typing import TYPE_CHECKING

from fryer.core.period import key_of
from fryer.core.publications import publication_key
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_pages import (
    PUBLISHED_FIELD,
    linked,
    refuse_gaps,
    refuse_one_file_for_many,
)

if TYPE_CHECKING:
    from datetime import datetime

    from fryer.core.declaration import Key, PageListing
    from fryer.core.period import Step
    from fryer.fetch.wordpress_pages import LinkedFile


@dataclass(frozen=True, kw_only=True)
class _Published:
    # A file of a period, and when the first page linking to it was published
    period: int
    url: str
    published: datetime


def publications_offered(
    *, text: str, listing: PageListing, step: Step, asked: str
) -> dict[Key, str]:
    """Read every file of each period a WordPress site's pages link to, by key.

    For a source that republishes a period's file on a page of its own,
    beside the page it supersedes, as NHS England revises each quarter of VTE
    risk assessment: a link is a period's file as files_offered reads one, but
    a period may have several. They are ordered by when the page first
    linking to each was published, which the answer gives as each page's
    date_gmt: the first is keyed by the period, as 2025-Q3, and each later
    one, a revision, by the period and the day, as
    2025-Q3-revised-2026-02-12, so a revision is a new key, and the keys of
    the files held stay theirs. Which of two files is the later is not for a
    run to guess, so two of one period published at one time, as two linked
    on one page are, fail the listing, as do two revisions of a period
    published on one day, whose keys would be one, a file linked for two
    periods, and a page that does not say when it was published. Every period
    from the start to the newest must have a file, as for files_offered.
    """
    files: dict[str, _Published] = {}
    for file in linked(text=text, listing=listing, step=step, asked=asked):
        dated = _dated(file=file, asked=asked)
        seen = files.get(file.url, dated)
        refuse_one_file_for_many(
            periods=(seen.period, dated.period),
            url=file.url,
            listing=listing,
            step=step,
        )
        # A file linked again on a later page was published with the first
        files[file.url] = min(seen, dated, key=attrgetter("published"))
    periods = {each.period for each in files.values()}
    refuse_gaps(periods=periods, listing=listing, step=step)
    offered: dict[Key, str] = {}
    for period in periods:
        offered |= _keyed(
            files=[each for each in files.values() if each.period == period],
            listing=listing,
            step=step,
        )
    return dict(sorted(offered.items()))


def _dated(*, file: LinkedFile, asked: str) -> _Published:
    if file.published is None:
        msg = (
            f"{asked} answered with a page without its {PUBLISHED_FIELD}, which"
            " tells a period's files apart"
        )
        raise FetchError(msg)
    return _Published(period=file.period, url=file.url, published=file.published)


def _keyed(
    *, files: list[_Published], listing: PageListing, step: Step
) -> dict[Key, str]:
    # One period's files, the first keyed by the period and each revision by
    # the day it was published
    ordered = sorted(files, key=attrgetter("published"))
    period = key_of(step=step, period=ordered[0].period)
    keyed = {period: ordered[0].url}
    for earlier, later in pairwise(ordered):
        if later.published == earlier.published:
            msg = (
                f"{listing.url} links to more than one file for {period}, each"
                f" published at {later.published.isoformat()}, so neither is the"
                f" later: {earlier.url} and {later.url}"
            )
            raise FetchError(msg)
        key = publication_key(period=period, revised_on=later.published.date())
        if key in keyed:
            msg = (
                f"{listing.url} links to more than one revision of {period}"
                f" published on {later.published.date()}, whose keys would be one:"
                f" {keyed[key]} and {later.url}"
            )
            raise FetchError(msg)
        keyed[key] = later.url
    return keyed
