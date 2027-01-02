from datetime import date
from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.core.period import period_span

if TYPE_CHECKING:
    from fryer.core.declaration import Key, Table

# A source that republishes a period's file beside the one it supersedes has a
# key for each publication: the period's first file is keyed by the period
# alone, so a key held from before its first revision keeps its meaning, and
# each revision by the period, this and the day it was published, as
# 2025-Q3-revised-2026-02-12. A revision's key sorts after its period's and
# before the next period's, so the keys sort in time order
REVISED = "-revised-"
# The source names of the columns the reader adds from the key, for a table
# that declares them: the first day of the key's period, and the day its
# revision was published, null for a period's first file
KEY_PERIOD = "key_period"
KEY_REVISED_ON = "key_revised_on"
FROM_KEY = (KEY_PERIOD, KEY_REVISED_ON)
# And the source name of the flag it adds beside a key column whose fields may
# end with a mark, as fryer.core.key_marks says, true where the field does
KEY_MARKED = "key_marked"
# Every name the reader adds, which no field of a file is read by
ADDED = (*FROM_KEY, KEY_MARKED)


class PublicationError(ValueError):
    pass


class Publication(FrozenModel):
    # What a key says of the file it holds: its period, from its first day to
    # its last, and the day it was revised, None for the period's first file
    first_day: date
    last_day: date
    revised_on: date | None


def publication_key(*, period: Key, revised_on: date | None) -> Key:
    return (
        period if revised_on is None else f"{period}{REVISED}{revised_on.isoformat()}"
    )


def publication_of(*, key: Key) -> Publication:
    period, revised, day = key.partition(REVISED)
    span = period_span(key=period)
    problem = (
        f"{key!r} is not a publication of a period, such as 2025-Q3 or"
        f" 2025-Q3{REVISED}2026-02-12"
    )
    if span is None:
        raise PublicationError(problem)
    if not revised:
        return Publication(first_day=span.first, last_day=span.last, revised_on=None)
    try:
        revised_on = date.fromisoformat(day)
    except ValueError as error:
        raise PublicationError(problem) from error
    # A round trip refuses what fromisoformat() lets through, such as 20260212
    if publication_key(period=period, revised_on=revised_on) != key:
        raise PublicationError(problem)
    return Publication(first_day=span.first, last_day=span.last, revised_on=revised_on)


def file_fields(*, table: Table, key: Key) -> list[str]:
    # The fields of a key's file: the declared columns it has, by their source
    # names, but for those the reader adds. Here, not with the reader, so the
    # raw checks count the same fields without the build
    return [
        name for name in table.source_names_in(key=key).values() if name not in ADDED
    ]
