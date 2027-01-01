from dataclasses import dataclass
from operator import attrgetter
from typing import TYPE_CHECKING

from fryer.core.period import key_of
from fryer.core.publications import publication_key
from fryer.core.revision_dating import RevisionDating
from fryer.core.wordpress_fields import PUBLISHED_FIELD
from fryer.fetch.errors import FetchError
from fryer.fetch.released import released_on
from fryer.fetch.wordpress_pages import (
    linked,
    refuse_doubles,
    refuse_gaps,
    refuse_one_file_for_many,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import date

    from fryer.core.declaration import Key, PageListing
    from fryer.core.period import Step
    from fryer.fetch.wordpress_pages import LinkedFile

# What a revision's link says after its name, as VTE risk assessment
# 2025-26: Quarter 1 (revised 2026-02-12) (CSV, 165KB), read in any case, and
# what a heading says before the day it was revised, as Quarter 1 2016/17 Data
# (April, May, June 2016; released 5 September 2016; originally revised 23 May
# 2017)
REVISED = "revised"
# How a heading writes that day, after the word revised and last in it: the
# day of the month, which may end as an ordinal, as 5th, then the month's name
# and the year, which may close the heading's brackets, as 2017)
REVISED_DAY = "%d %B %Y"
DAY_WORDS = 3
ORDINALS = ("st", "nd", "rd", "th")
CLOSING = ");,."


@dataclass(frozen=True, kw_only=True)
class _Revision:
    # A revision of a period, and the day it is dated by
    period: int
    url: str
    revised_on: date


def publications_offered(
    *,
    text: str,
    listing: PageListing,
    step: Step,
    asked: str,
    dated_by: RevisionDating,
) -> dict[Key, str]:
    """Read every file of each period a WordPress site's pages link to, by key.

    For a source that republishes a period's file on a page of its own,
    beside the page it supersedes, as NHS England revises each quarter of VTE
    risk assessment, and says so in the link: a link is a period's file as
    files_offered reads one, and a revision where its text, after what its
    name reads, says revised. A period's first file is keyed by the period,
    as 2025-Q3, and each revision by the period and the day the page first
    linking to it was published, its date_gmt, as
    2025-Q3-revised-2026-02-12, or, where the source dates a revision by its
    heading, the day the heading it is linked under says it was revised. So
    each key is held to a file by what its link says, never by its place
    among the files listed, and a page taken down or dated anew moves no key
    to another file. Which file is a key's is not for a run to guess, so as
    for files_offered, a period with two first files, as when a new period's
    page names its file as the last's, fails the listing, and so does a
    period with a revision but no first file, as when the first file's page
    is taken down; two revisions of a period on one day, whose keys would be
    one, a revision linked where it is dated by different days, which would
    date it by either, a file linked as two keys, and a revision's page that
    does not say when it was published, or its heading when it was revised,
    fail it too, as does a heading over revisions of more than one period,
    which would date each by the one day. Every period from the start to the
    newest must have a first file.
    """
    firsts: dict[int, str] = {}
    revisions: dict[str, _Revision] = {}
    headed: dict[str, set[int]] = {}
    for file in linked(text=text, listing=listing, step=step, asked=asked):
        if REVISED not in file.after.casefold():
            refuse_doubles(found=firsts, file=file, listing=listing, step=step)
            firsts[file.period] = file.url
            continue
        revision = _revision(file=file, asked=asked, dated_by=dated_by)
        seen = revisions.get(file.url, revision)
        refuse_one_file_for_many(
            keys=[key_of(step=step, period=each.period) for each in (seen, revision)],
            url=file.url,
            listing=listing,
        )
        _refuse_two_days(
            seen=seen, revision=revision, listing=listing, dated_by=dated_by
        )
        revisions[file.url] = seen
        headed.setdefault(file.heading, set()).add(file.period)
    if dated_by == RevisionDating.HEADING:
        _refuse_headings_of_many(headed=headed, listing=listing, step=step)
    _refuse_unrevisable(firsts=firsts, revisions=revisions, listing=listing, step=step)
    refuse_gaps(periods=firsts.keys(), listing=listing, step=step)
    offered = {key_of(step=step, period=period): url for period, url in firsts.items()}
    for revision in sorted(revisions.values(), key=attrgetter("revised_on")):
        key = publication_key(
            period=key_of(step=step, period=revision.period),
            revised_on=revision.revised_on,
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


def _revision(*, file: LinkedFile, asked: str, dated_by: RevisionDating) -> _Revision:
    match dated_by:
        case RevisionDating.PAGE:
            revised_on = _published_on(file=file, asked=asked)
        case _:  # RevisionDating.HEADING
            revised_on = _revised_on(file=file, asked=asked)
    return _Revision(period=file.period, url=file.url, revised_on=revised_on)


def _published_on(*, file: LinkedFile, asked: str) -> date:
    if file.published is None:
        msg = (
            f"{asked} answered with a page without its {PUBLISHED_FIELD}, which"
            " dates the revision it links to"
        )
        raise FetchError(msg)
    return file.published.date()


def _revised_on(*, file: LinkedFile, asked: str) -> date:
    day = _day_revised(heading=file.heading)
    if day is None:
        msg = (
            f"{asked} answered with a page linking to a revision, {file.url},"
            " under a heading that does not say once the day it was revised,"
            f" which dates it: {file.heading!r}"
        )
        raise FetchError(msg)
    return day


def _day_revised(*, heading: str) -> date | None:
    # The day after the word revised, said once and nothing after it but the
    # marks that close the heading, so a heading that says another day, as
    # originally revised 1 May 2015, and then 4th December 2015, is not read
    # as either
    _, revised, after = heading.casefold().partition(REVISED)
    words = after.rstrip().rstrip(CLOSING).split()
    if not revised or len(words) != DAY_WORDS:
        return None
    first, month, year = words
    for ordinal in ORDINALS:
        first = first.removesuffix(ordinal)
    return released_on(name=f"{first} {month} {year}", names=(REVISED_DAY,))


def _refuse_headings_of_many(
    *, headed: Mapping[str, set[int]], listing: PageListing, step: Step
) -> None:
    # A heading dates the revisions of its own period, so one over revisions
    # of two, as when the next period's heading is written as no heading and
    # its revision falls under this one, is not taken to date either
    for heading, periods in headed.items():
        if len(periods) > 1:
            keys = " and ".join(
                key_of(step=step, period=each) for each in sorted(periods)
            )
            msg = (
                f"{listing.url} links to revisions of {keys} under one heading,"
                f" {heading!r}, which dates the revisions of one period alone,"
                " so which day each is of is not for a run to guess"
            )
            raise FetchError(msg)


def _refuse_two_days(
    *,
    seen: _Revision,
    revision: _Revision,
    listing: PageListing,
    dated_by: RevisionDating,
) -> None:
    # A revision linked where it is dated by different days, as when a
    # quarter's first page links a later revision too, is dated by either, and
    # which published it is not for a run to guess: by the older, a newer
    # revision would be taken for an older, and by the newer, the other way
    days = sorted({each.revised_on for each in (seen, revision)})
    if len(days) > 1:
        msg = (
            f"{listing.url} links to one revision, {revision.url},"
            f" {_dated_where(dated_by=dated_by)}"
            f" {' and '.join(str(day) for day in days)}, so which day it is of"
            " is not for a run to guess"
        )
        raise FetchError(msg)


def _dated_where(*, dated_by: RevisionDating) -> str:
    match dated_by:
        case RevisionDating.PAGE:
            return "from pages published on"
        case _:  # RevisionDating.HEADING
            return "under headings that say it was revised on"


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
