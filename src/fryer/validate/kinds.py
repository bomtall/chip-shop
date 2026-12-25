import math
from typing import TYPE_CHECKING

from fryer.core.vocabulary import ColumnKind, of_kind
from fryer.validate.dates import NotInTheFuture
from fryer.validate.formats import Format, TextFormat
from fryer.validate.structure import NotNull
from fryer.validate.values import ValueRange

if TYPE_CHECKING:
    from fryer.core.declaration import Table
    from fryer.validate.validator import Validator

# The UK, the Channel Islands and the Isle of Man as a box, a little wide, since
# its outline needs the geometry validators
_LATITUDES = (49.0, 61.0)
_LONGITUDES = (-8.7, 1.8)
# The British National Grid, in metres from its origin, which holds Great
# Britain and the islands near it
_EASTINGS = (0, 700_000)
_NORTHINGS = (0, 1_300_000)


def kind_validators(*, column: str, kind: ColumnKind) -> tuple[Validator, ...]:
    # What each kind attaches to a column of it. A kind decides whether its
    # column may be null: a postcode or a place may be unknown, a price or a
    # date may not
    match kind:
        case ColumnKind.IDENTIFIER:
            attached: tuple[Validator, ...] = ()
        case ColumnKind.MONEY_GBP:
            attached = (
                NotNull(column=column),
                ValueRange(column=column, low=0, high=math.inf),
            )
        case ColumnKind.EVENT_DATE:
            attached = (NotNull(column=column), NotInTheFuture(column=column))
        case ColumnKind.POSTCODE:
            attached = (TextFormat(column=column, format=Format.POSTCODE),)
        case ColumnKind.LSOA_CODE:
            attached = (TextFormat(column=column, format=Format.LSOA_CODE),)
        case ColumnKind.GSS_CODE:
            attached = (TextFormat(column=column, format=Format.GSS_CODE),)
        case ColumnKind.LATITUDE:
            attached = (
                ValueRange(column=column, low=_LATITUDES[0], high=_LATITUDES[1]),
            )
        case ColumnKind.LONGITUDE:
            attached = (
                ValueRange(column=column, low=_LONGITUDES[0], high=_LONGITUDES[1]),
            )
        case ColumnKind.EASTING:
            attached = (ValueRange(column=column, low=_EASTINGS[0], high=_EASTINGS[1]),)
        case _:  # ColumnKind.NORTHING
            attached = (
                ValueRange(column=column, low=_NORTHINGS[0], high=_NORTHINGS[1]),
            )

    return attached


def identifier_columns(*, table: Table) -> frozenset[str]:
    # The columns the profiler keeps exact extremes for, and no moments
    return frozenset(of_kind(table=table, kind=ColumnKind.IDENTIFIER))
