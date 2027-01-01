from enum import StrEnum, auto
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fryer.core.declaration import Source


class RevisionDating(StrEnum):
    # What dates a revision a source of publications links to: the day the
    # page linking to it was published, as a page a revision is put up on
    # is; or the day the heading it is linked under says it was revised, as
    # where a page was put up before the revisions it links to, or long
    # after them; or the last of the days the heading says, where it says the
    # file was revised on more than one, in order, each joined to the one
    # before as originally revised 1 May 2015, and then 4th December 2015
    # joins them, as the file linked is the one revised last
    PAGE = auto()
    HEADING = auto()
    HEADING_LAST_DAY = auto()


# The param of a source of publications that says which, page where not given.
# Here, not with the listing, so a declaration that gives another is refused as
# it loads, and not in fryer.core.publications, which the build reads, as a
# revision's key says its day however it was dated
REVISIONS_DATED_BY = "revisions_dated_by"


class RevisionDatingError(ValueError):
    pass


def revision_dating_of(*, source: Source) -> RevisionDating:
    value = source.params.get(REVISIONS_DATED_BY, RevisionDating.PAGE)
    try:
        return RevisionDating(value)
    except ValueError as error:
        msg = (
            f"params.{REVISIONS_DATED_BY} is {value!r}, which is none of"
            f" {', '.join(RevisionDating)}"
        )
        raise RevisionDatingError(msg) from error
