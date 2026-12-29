import math
from typing import TYPE_CHECKING

from fryer.core.vocabulary import ColumnKind, of_kind
from fryer.validate.dates import NotInTheFuture
from fryer.validate.formats import Format, TextFormat
from fryer.validate.structure import NotNull
from fryer.validate.values import ValueRange

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import Table
    from fryer.validate.validator import Validator

# The UK, the Channel Islands and the Isle of Man as a box, a little wide, since
# its outline needs the geometry validators; the British National Grid, in
# metres from its origin, which holds Great Britain and the islands near it;
# and a share, none of a whole to all of it
_RANGES: Mapping[ColumnKind, tuple[float, float]] = {
    ColumnKind.LATITUDE: (49.0, 61.0),
    ColumnKind.LONGITUDE: (-8.7, 1.8),
    ColumnKind.EASTING: (0, 700_000),
    ColumnKind.NORTHING: (0, 1_300_000),
    ColumnKind.SHARE: (0, 1),
}
# The kinds of text whose every value takes a shape of one format
_FORMATS: Mapping[ColumnKind, Format] = {
    ColumnKind.POSTCODE: Format.POSTCODE,
    ColumnKind.LSOA_CODE: Format.LSOA_CODE,
    ColumnKind.LSOA_OR_DATA_ZONE: Format.LSOA_OR_DATA_ZONE,
    ColumnKind.GSS_CODE: Format.GSS_CODE,
}


def kind_validators(*, column: str, kind: ColumnKind) -> tuple[Validator, ...]:
    # What each kind attaches to a column of it. A kind decides whether its
    # column may be null: a postcode or a place may be unknown, a price or a
    # date may not
    if kind in _FORMATS:
        return (TextFormat(column=column, format=_FORMATS[kind]),)
    if kind in _RANGES:
        low, high = _RANGES[kind]
        return (ValueRange(column=column, low=low, high=high),)
    match kind:
        case ColumnKind.MONEY_GBP:
            return (
                NotNull(column=column),
                ValueRange(column=column, low=0, high=math.inf),
            )
        case ColumnKind.EVENT_DATE:
            return (NotNull(column=column), NotInTheFuture(column=column))
        case _:  # ColumnKind.IDENTIFIER
            return ()


def identifier_columns(*, table: Table) -> frozenset[str]:
    # The columns the profiler keeps exact extremes for, and no moments
    return frozenset(of_kind(table=table, kind=ColumnKind.IDENTIFIER))
