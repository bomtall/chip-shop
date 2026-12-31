from dataclasses import dataclass
from operator import attrgetter
from typing import TYPE_CHECKING

from fryer.core.period import key_of
from fryer.core.publications import publication_key
from fryer.core.wordpress_fields import PUBLISHED_FIELD
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_pages import (
    linked,
    refuse_doubles,
    refuse_gaps,
    refuse_one_file_for_many,
)

if TYPE_CHECKING:
    from datetime import datetime

    from fryer.core.declaration import Key, PageListing
    from fryer.core.period import Step
    from fryer.fetch.wordpress_pages import LinkedFile

# What a revision's link says after its name, as VTE risk assessment
# 2025-26: Quarter 1 (revised 2026-02-12) (CSV, 165KB), read in any case
REVISED = "revised"


@dataclass(frozen=True, kw_only=True)
class _Revision:
    # A revision of a period, and when the first page linking to it was
    # published
    period: int
    url: str
    published: datetime


def publications_offered(
    *, text: str, listing: PageListing, step: Step, asked: str
) -> dict[Key, str]:
    """Read every file of each period a WordPress site's pages link to, by key.

    For a source that republishes a period's file on a page of its own,
    beside the page it supersedes, as NHS England revises each quarter of VTE
    risk assessment, and says so in the link: a link is a period's file as
    files_offered reads one, and a revision where its text, after what its
    name reads, says revised. A period's first file is keyed by the period,
    as 2025-Q3, and each revision by the period and the day the page first
    linking to it was published, its date_gmt, as
    2025-Q3-revised-2026-02-12. So each key is held to a file by what its link
    says, never by its place among the files listed, and a page taken down or
    dated anew moves no key to another file. Which file is a key's is not for
    a run to guess, so as for files_offered, a period with two first files,
    as when a new period's page names its file as the last's, fails the
    listing, and so does a period with a revision but no first file, as when
    the first file's page is taken down; two revisions of a period on one
    day, whose keys would be one, a revision linked from pages published on
    different days, which would date it by either, a file linked as two keys,
    and a revision's page that does not say when it was published fail it
    too. Every period from the start to the newest must have a first file.
    """
    firsts: dict[int, str] = {}
    revisions: dict[str, _Revision] = {}
    for file in linked(text=text, listing=listing, step=step, asked=asked):
        if REVISED not in file.after.casefold():
            refuse_doubles(found=firsts, file=file, listing=listing, step=step)
            firsts[file.period] = file.url
            continue
        revision = _revision(file=file, asked=asked)
        seen = revisions.get(file.url, revision)
        refuse_one_file_for_many(
            keys=[key_of(step=step, period=each.period) for each in (seen, revision)],
            url=file.url,
            listing=listing,
        )
        _refuse_two_days(seen=seen, revision=revision, listing=listing)
        revisions[file.url] = seen
    _refuse_unrevisable(firsts=firsts, revisions=revisions, listing=listing, step=step)
    refuse_gaps(periods=firsts.keys(), listing=listing, step=step)
    offered = {key_of(step=step, period=period): url for period, url in firsts.items()}
    for revision in sorted(revisions.values(), key=attrgetter("published")):
        key = publication_key(
            period=key_of(step=step, period=revision.period),
            revised_on=revision.published.date(),
        )
        if key in offered:
            msg = (
                f"{listing.url} links to more than one revision for {key}:"
                f" {offered[key]} and {revision.url}"
            )
            raise FetchError(msg)
        refuse_one_file_for_many(
            keys=[key, *(each for each, url in offered.items() if url == revision.url)],
            url=revision.url,
            listing=listing,
        )
        offered[key] = revision.url
    return dict(sorted(offered.items()))


def _revision(*, file: LinkedFile, asked: str) -> _Revision:
    if file.published is None:
        msg = (
            f"{asked} answered with a page without its {PUBLISHED_FIELD}, which"
            " dates the revision it links to"
        )
        raise FetchError(msg)
    return _Revision(period=file.period, url=file.url, published=file.published)


def _refuse_two_days(
    *, seen: _Revision, revision: _Revision, listing: PageListing
) -> None:
    # A revision linked from pages published on different days, as when a
    # quarter's first page links a later revision too, is dated by either, and
    # which published it is not for a run to guess: by the older, a newer
    # revision would be taken for an older, and by the newer, the other way
    days = sorted({each.published.date() for each in (seen, revision)})
    if len(days) > 1:
        msg = (
            f"{listing.url} links to one revision, {revision.url}, from pages"
            f" published on {' and '.join(str(day) for day in days)}, so which"
            " day it is of is not for a run to guess"
        )
        raise FetchError(msg)


def _refuse_unrevisable(
    *,
    firsts: dict[int, str],
    revisions: dict[str, _Revision],
    listing: PageListing,
    step: Step,
) -> None:
    # A revision is of a first file, so one alone is not taken for its
    # period's, as when the first file's page is taken down: the key held of
    # it would move to the revision
    alone = sorted(
        {
            key_of(step=step, period=each.period)
            for each in revisions.values()
            if each.period not in firsts
        }
    )
    if alone:
        msg = (
            f"{listing.url} links to a revision of {', '.join(alone)}, but to no"
            " first file of it, which its key holds"
        )
        raise FetchError(msg)
