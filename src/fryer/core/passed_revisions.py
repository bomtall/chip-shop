from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from fryer.core.declaration import Key
from fryer.core.frozen import FrozenModel
from fryer.core.publications import PublicationError, publication_of
from fryer.core.sheet_layout import LayoutError, parted, parted_of

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The param of a source of publications that names the revisions its listing
# passes over, each by its key and the url of the file it is linked to,
# joined by at, and parted by a semicolon, as 2014-Q4-revised-2015-12-04 at
# the url of VTE-Risk-Assessment-Quarter-3-2014-15-Revised-CSV-49KB.csv:
# each one the source links to whose file cannot be read as its table is
# declared, as one laid out otherwise than every other file of the source, so
# it is left out whole and by name, rather than fail every build of it. Its
# period keeps its other files. The url as well as the key, so a file linked
# anew under the same key, as a corrected one put up under the same heading,
# is read, not passed over unseen. Here, not with the listing, so a
# declaration that names a key of no revision is refused as it loads
REVISIONS_PASSED_OVER = "revisions_passed_over"
AT = " at "
HTTPS = "https"


class PassedRevisionsError(ValueError):
    pass


class PassedRevision(FrozenModel):
    # A revision passed over: its key, and the url of its file
    key: Key
    url: str


def revisions_passed_over_of(*, source: Source) -> tuple[PassedRevision, ...]:
    # None passed over where not given, so a source that does not give it
    # lists every revision it links to, as before
    says = (
        "each revision the listing passes over, its key, at, and the url of its"
        " file, the revisions"
    )
    try:
        parts = parted_of(
            source=source,
            name=REVISIONS_PASSED_OVER,
            says=says,
            empty="as a blank field names no revision",
        )
    except LayoutError as error:
        raise PassedRevisionsError(str(error)) from error
    if parts is None:
        return ()
    passed = tuple(_passed(part=part, source=source) for part in parts)
    keys = [each.key for each in passed]
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        msg = (
            f"params.{REVISIONS_PASSED_OVER} names {parted(texts=repeated)} more"
            " than once"
        )
        raise PassedRevisionsError(msg)
    return passed


def _passed(*, part: str, source: Source) -> PassedRevision:
    key, at, url = part.partition(AT)
    if not (at and _is_revision(key=key)):
        msg = (
            f"params.{REVISIONS_PASSED_OVER} names {part}, which is no revision's"
            f" key, as 2014-Q4-revised-2015-12-04 is, then{AT}and its file's url,"
            " and a period's first file is never passed over"
        )
        raise PassedRevisionsError(msg)
    parts = urlsplit(url)
    if parts.scheme != HTTPS or parts.hostname not in source.hosts:
        msg = (
            f"params.{REVISIONS_PASSED_OVER} names {url} as the file of {key},"
            f" which is no url of the source's hosts, {', '.join(source.hosts)}"
        )
        raise PassedRevisionsError(msg)
    return PassedRevision(key=key, url=url)


def _is_revision(*, key: Key) -> bool:
    try:
        publication = publication_of(key=key)
    except PublicationError:
        return False
    return publication.revised_on is not None
