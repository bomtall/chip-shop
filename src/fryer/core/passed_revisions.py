from typing import TYPE_CHECKING

from fryer.core.publications import PublicationError, publication_of
from fryer.core.sheet_layout import LayoutError, parted_of

if TYPE_CHECKING:
    from fryer.core.declaration import Key, Source

# The param of a source of publications that names the revisions its listing
# passes over, by their keys parted by a semicolon, as
# 2014-Q4-revised-2015-12-04: each one the source links to whose file cannot
# be read as its table is declared, as one laid out otherwise than every other
# file of the source, so it is left out whole and by name, rather than fail
# every build of it. Its period keeps its other files. Here, not with the
# listing, so a declaration that names a key of no revision is refused as it
# loads
REVISIONS_PASSED_OVER = "revisions_passed_over"


class PassedRevisionsError(ValueError):
    pass


def revisions_passed_over_of(*, source: Source) -> tuple[Key, ...]:
    # None passed over where not given, so a source that does not give it
    # lists every revision it links to, as before
    says = "the key of each revision the listing passes over, the keys"
    try:
        keys = parted_of(
            source=source,
            name=REVISIONS_PASSED_OVER,
            says=says,
            empty="as a blank field names no revision",
        )
    except LayoutError as error:
        raise PassedRevisionsError(str(error)) from error
    if keys is None:
        return ()
    unrevised = [key for key in keys if not _is_revision(key=key)]
    if unrevised:
        msg = (
            f"params.{REVISIONS_PASSED_OVER} names {', '.join(unrevised)}, which is"
            " no revision's key, as 2014-Q4-revised-2015-12-04 is, and a period's"
            " first file is never passed over"
        )
        raise PassedRevisionsError(msg)
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        msg = (
            f"params.{REVISIONS_PASSED_OVER} names {', '.join(repeated)} more than once"
        )
        raise PassedRevisionsError(msg)
    return keys


def _is_revision(*, key: Key) -> bool:
    try:
        publication = publication_of(key=key)
    except PublicationError:
        return False
    return publication.revised_on is not None
