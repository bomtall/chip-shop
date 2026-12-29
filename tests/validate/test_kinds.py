import math

import pytest

from fryer.core.declaration import Column, DType, Table
from fryer.core.vocabulary import NEVER_NULL_KINDS, ColumnKind
from fryer.validate.dates import NotInTheFuture
from fryer.validate.formats import Format, TextFormat
from fryer.validate.kinds import identifier_columns, kind_validators
from fryer.validate.structure import NotNull
from fryer.validate.values import ValueRange

SUITES = {
    ColumnKind.IDENTIFIER: (),
    ColumnKind.MONEY_GBP: (
        NotNull(column="value"),
        ValueRange(column="value", low=0, high=math.inf),
    ),
    ColumnKind.EVENT_DATE: (NotNull(column="value"), NotInTheFuture(column="value")),
    ColumnKind.POSTCODE: (TextFormat(column="value", format=Format.POSTCODE),),
    ColumnKind.LSOA_CODE: (TextFormat(column="value", format=Format.LSOA_CODE),),
    ColumnKind.LSOA_OR_DATA_ZONE: (
        TextFormat(column="value", format=Format.LSOA_OR_DATA_ZONE),
    ),
    ColumnKind.GSS_CODE: (TextFormat(column="value", format=Format.GSS_CODE),),
    ColumnKind.LATITUDE: (ValueRange(column="value", low=49.0, high=61.0),),
    ColumnKind.LONGITUDE: (ValueRange(column="value", low=-8.7, high=1.8),),
    ColumnKind.EASTING: (ValueRange(column="value", low=0, high=700_000),),
    ColumnKind.NORTHING: (ValueRange(column="value", low=0, high=1_300_000),),
    ColumnKind.SHARE: (ValueRange(column="value", low=0, high=1),),
}


def test_every_kind_has_a_suite() -> None:
    assert set(SUITES) == set(ColumnKind)


@pytest.mark.parametrize("kind", list(ColumnKind))
def test_each_kind_attaches_exactly_its_suite(kind: ColumnKind) -> None:
    assert kind_validators(column="value", kind=kind) == SUITES[kind]


@pytest.mark.parametrize("kind", list(ColumnKind))
def test_the_kinds_never_null_are_those_that_attach_not_null(kind: ColumnKind) -> None:
    # So a column absent from some keys, and null there, is of no kind that
    # would fail every such key
    attached = kind_validators(column="value", kind=kind)

    assert (NotNull(column="value") in attached) == (kind in NEVER_NULL_KINDS)


def test_identifiers_come_from_the_kind() -> None:
    table = Table(
        primary_key=("sale_id",),
        columns={
            "sale_id": Column(dtype=DType.I64, kind=ColumnKind.IDENTIFIER),
            "price": Column(dtype=DType.I64, kind=ColumnKind.MONEY_GBP),
            "rooms": Column(dtype=DType.I64),
            "area_id": Column(dtype=DType.I64, kind=ColumnKind.IDENTIFIER),
        },
    )

    assert identifier_columns(table=table) == {"sale_id", "area_id"}
