from dataclasses import dataclass
from itertools import pairwise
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
    from fryer.core.passed_revisions import PassedRevision
    from fryer.core.period import Step
    from fryer.fetch.wordpress_pages import LinkedFile

# What a revision's link says after its name, as VTE risk assessment
# 2025-26: Quarter 1 (revised 2026-02-12) (CSV, 165KB), or as
# VTE-Risk-Assessment-Q1-2014-15- May Revisions (CSV, 49KB) says it is one of
# a quarter's revisions, read in any case; and what a heading says before the
# day it was revised, as Quarter 1 2016/17 Data (April, May, June 2016;
# released 5 September 2016; originally revised 23 May 2017)
REVISED = "revised"
SAYS_REVISED = (REVISED, "revision")
# How a heading writes that day, after the word revised and last in it: the
# day of the month, which may end as an ordinal, as 5th, then the month's name
# and the year, which may close the heading's brackets, as 2017)
REVISED_DAY = "%d %B %Y"
DAY_WORDS = 3
ORDINALS = ("st", "nd", "rd", "th")
CLOSING = ");,."
# How a heading that says a file was revised on more than one day joins each
# day to the one before, as originally revised 1 May 2015, and then 4th
# December 2015, read in any case
AND_THEN = ", and then "


@dataclass(frozen=True, kw_only=True)
class Revisions:
    # How the revisions a source links to are listed: what dates each, and
    # those it passes over
    dated_by: RevisionDating
    passed_over: tuple[PassedRevision, ...]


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
    revisions: Revisions,
) -> dict[Key, str]:
    """Read every file of each period a WordPress site's pages link to, by key.

    For a source that republishes a period's file on a page of its own,
    beside the page it supersedes, as NHS England revises each quarter of VTE
    risk assessment, and says so in the link: a link is a period's file as
    files_offered reads one, and a revision where its text, after what its
    name reads, says revised or revision. A period's first file is keyed by
    the period, as 2025-Q3, and each revision by the period and the day the
    page first linking to it was published, its date_gmt, as
    2025-Q3-revised-2026-02-12, or, where the source dates a revision by its
    heading, the day the heading it is linked under says it was revised, or
    the last such day it says. So each key is held to a file by what its
    link says, never by its place among the files listed, and a page taken
    down or dated anew moves no key to another file. Which file is a key's
    is not for a run to guess, so as for files_offered, a period with two
    first files, as when a new period's page names its file as the last's,
    fails the listing, and so does a period with a revision but no first
    file, as when the first file's page is taken down; two revisions of a
    period on one day, whose keys would be one, a revision linked where it is
    dated by different days, which would date it by either, a file linked as
    two keys, and a revision's page that does not say when it was published,
    or its heading when it was revised, fail it too, as does a heading over
    revisions of more than one period, which would date each by the one day.
    Every period from the start to the newest must have a first file. A
    revision the source says to pass over is left out, by its key, and one
    it says to that is not linked fails the listing, as its file may be
    linked anew under another key.
    """
    dated_by = revisions.dated_by
    firsts: dict[int, str] = {}
    linked_revisions: dict[str, _Revision] = {}
    headed: dict[str, set[int]] = {}
    for file in linked(text=text, listing=listing, step=step, asked=asked):
        if not any(word in file.after.casefold() for word in SAYS_REVISED):
            refuse_doubles(found=firsts, file=file, listing=listing, step=step)
            firsts[file.period] = file.url
            continue
        revision = _revision(file=file, asked=asked, dated_by=dated_by)
        seen = linked_revisions.get(file.url, revision)
        refuse_one_file_for_many(
            keys=[key_of(step=step, period=each.period) for each in (seen, revision)],
            url=file.url,
            listing=listing,
        )
        _refuse_two_days(
            seen=seen, revision=revision, listing=listing, dated_by=dated_by
        )
        linked_revisions[file.url] = seen
        headed.setdefault(file.heading, set()).add(file.period)
    if dated_by != RevisionDating.PAGE:
        _refuse_headings_of_many(headed=headed, listing=listing, step=step)
    _refuse_unrevisable(
        firsts=firsts, revisions=linked_revisions, listing=listing, step=step
    )
    refuse_gaps(periods=firsts.keys(), listing=listing, step=step)
    offered = {key_of(step=step, period=period): url for period, url in firsts.items()}
    for revision in sorted(linked_revisions.values(), key=attrgetter("revised_on")):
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
    passed_over = {each.key for each in revisions.passed_over}
    _refuse_unlinked(
        passed_over=revisions.passed_over, offered=offered, listing=listing
    )
    return {key: url for key, url in sorted(offered.items()) if key not in passed_over}


def _refuse_unlinked(
    *,
    passed_over: tuple[PassedRevision, ...],
    offered: Mapping[Key, str],
    listing: PageListing,
) -> None:
    # A revision passed over is one the source links to, at the file it names,
    # so one it no longer links, or dates otherwise, is seen, not left named
    # unread, and so is a file linked anew under its key, as a corrected one
    unlinked = [each.key for each in passed_over if each.key not in offered]
    if unlinked:
        msg = (
            f"{listing.url} links to no revision {', '.join(unlinked)}, which its"
            " source passes over, so its file is gone or linked under another key"
        )
        raise FetchError(msg)
    for each in passed_over:
        if offered[each.key] != each.url:
            msg = (
                f"{listing.url} links to {offered[each.key]} for {each.key}, not"
                f" {each.url}, the file its source passes over, so a file linked"
                " anew is read, not passed over unseen"
            )
            raise FetchError(msg)


def _revision(*, file: LinkedFile, asked: str, dated_by: RevisionDating) -> _Revision:
    match dated_by:
        case RevisionDating.PAGE:
            revised_on = _published_on(file=file, asked=asked)
        case RevisionDating.HEADING:
            revised_on = _revised_on(file=file, asked=asked, last=False)
        case _:  # RevisionDating.HEADING_LAST_DAY
            revised_on = _revised_on(file=file, asked=asked, last=True)
    return _Revision(period=file.period, url=file.url, revised_on=revised_on)


def _published_on(*, file: LinkedFile, asked: str) -> date:
    if file.published is None:
        msg = (
            f"{asked} answered with a page without its {PUBLISHED_FIELD}, which"
            " dates the revision it links to"
        )
        raise FetchError(msg)
    return file.published.date()


def _revised_on(*, file: LinkedFile, asked: str, last: bool) -> date:
    day = _day_revised(heading=file.heading, last=last)
    if day is None:
        says = (
            "say the days it was revised in order, each after the first following"
            f" {AND_THEN.strip()!r}, and nothing after the last"
            if last
            else "say once the day it was revised"
        )
        msg = (
            f"{asked} answered with a page linking to a revision, {file.url},"
            f" under a heading that does not {says}, which dates it:"
            f" {file.heading!r}"
        )
        raise FetchError(msg)
    return day


def _day_revised(*, heading: str, last: bool) -> date | None:
    # The day after the word revised, with nothing after it but the marks
    # that close the heading. Said once, so a heading that says another day,
    # as originally revised 1 May 2015, and then 4th December 2015, is not
    # read as either; or, where last is true, the last of the days it says,
    # each joined to the one before as that heading joins them and each after
    # the one before, so a heading that says anything else after the word
    # revised, as a day it was released, or its days out of order, is not
    # read as any
    _, revised, after = heading.casefold().partition(REVISED)
    days = _days(said=after.rstrip().rstrip(CLOSING))
    if not (revised and days) or (len(days) > 1 and not last):
        return None
    if any(later <= earlier for earlier, later in pairwise(days)):
        return None
    return days[-1]


def _days(*, said: str) -> list[date]:
    # Each day a heading says after the word revised, joined to the one
    # before; none where any part of it is no day
    days: list[date] = []
    for part in said.split(AND_THEN):
        day = _day(words=part.split())
        if day is None:
            return []
        days.append(day)
    return days


def _day(*, words: list[str]) -> date | None:
    # A day as a heading writes it: the day of the month, which may end as an
    # ordinal, then the month's name and the year
    if len(words) != DAY_WORDS:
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
        case _:  # RevisionDating.HEADING or RevisionDating.HEADING_LAST_DAY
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
