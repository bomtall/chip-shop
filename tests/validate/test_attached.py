import math
from datetime import UTC, datetime

import polars as pl
import pytest

from fryer.core.declaration import DUPLICATE, REPEAT, Column, DType, Table
from fryer.core.vocabulary import BoundStatistic, ColumnKind, Suite
from fryer.validate.attached import table_validators
from fryer.validate.dates import Interval, NoDateGaps, NotInTheFuture
from fryer.validate.distribution import (
    Kurtosis,
    Maximum,
    Mean,
    Median,
    Minimum,
    Skew,
    StandardDeviation,
)
from fryer.validate.formats import Format, TextFormat
from fryer.validate.kinds import identifier_columns
from fryer.validate.primary_key import PrimaryKeyNotNull, PrimaryKeyUnique
from fryer.validate.profiler import profile_data
from fryer.validate.structure import ColumnsMatch, ColumnType, NotNull
from fryer.validate.validator import (
    NO_INPUTS,
    Baseline,
    Subject,
    Validator,
    ValidatorName,
)
from fryer.validate.values import AllowedValues, ValueRange
from tests.examples.golden import collected, declaration, fixtures

ASSET = "land_registry.price_paid"
# The morning after the last day of the newest fixture
JUDGED_AT = datetime(2025, 1, 1, 6, 0, tzinfo=UTC)
NO_BASELINE = Baseline(previous=None, neighbours=())


def _land_registry() -> Table:
    table = declaration(asset=ASSET).table
    assert table is not None
    return table


def _land_registry_validators() -> tuple[Validator, ...]:
    return table_validators(table=_land_registry(), keys=declaration(asset=ASSET).keys)


def _text(*, name: str) -> ColumnType:
    return ColumnType(column=name, dtype=DType.STR)


def test_land_registry_gets_its_validators() -> None:
    table = _land_registry()

    assert _land_registry_validators() == (
        ColumnsMatch(columns=tuple(table.columns)),
        PrimaryKeyUnique(columns=("id_transaction",)),
        PrimaryKeyNotNull(columns=("id_transaction",)),
        _text(name="id_transaction"),
        ColumnType(column="price", dtype=DType.I64),
        NotNull(column="price"),
        ValueRange(column="price", low=0, high=math.inf),
        Median(
            column="price",
            low=20_000,
            high=2_000_000,
            max_change=None,
            change=None,
            minimum_baseline=None,
        ),
        ColumnType(column="date", dtype=DType.DATE),
        NotNull(column="date"),
        NotInTheFuture(column="date"),
        _text(name="postcode"),
        TextFormat(column="postcode", format=Format.POSTCODE),
        _text(name="property_type"),
        AllowedValues(
            column="property_type",
            allowed=(
                "detached",
                "semi_detached",
                "terraced",
                "flats_or_maisonettes",
                "other",
            ),
        ),
        _text(name="old_new"),
        AllowedValues(column="old_new", allowed=("new", "old")),
        _text(name="tenure_duration"),
        AllowedValues(
            column="tenure_duration", allowed=("freehold", "leasehold", "unknown")
        ),
        _text(name="primary_addressable_object_name"),
        _text(name="secondary_addressable_object_name"),
        _text(name="street"),
        _text(name="locality"),
        _text(name="town_city"),
        _text(name="district"),
        _text(name="county"),
        _text(name="transaction_type"),
        AllowedValues(
            column="transaction_type",
            allowed=("standard_price_paid_entry", "additional_price_paid_entry"),
        ),
        _text(name="record_status_monthly_file_only"),
        AllowedValues(
            column="record_status_monthly_file_only",
            allowed=("addition", "change", "delete"),
        ),
        # Its yearly series judged by month, as each key is a year
        NoDateGaps(column="date", interval=Interval.MONTH),
    )


def _failed(*, data: pl.LazyFrame, key: str) -> list[tuple[ValidatorName, str | None]]:
    table = _land_registry()
    subject = Subject(
        asset=ASSET,
        key=key,
        data=data,
        inputs=NO_INPUTS,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=NO_BASELINE,
        judged_at=JUDGED_AT,
    )
    checks = (
        validator.check(subject=subject) for validator in _land_registry_validators()
    )
    return [
        (check.validator, check.column_name) for check in checks if not check.passed
    ]


@pytest.mark.parametrize("key", list(fixtures(asset=ASSET)))
def test_the_land_registry_fixture_passes_them(key: str) -> None:
    built = collected(asset=ASSET, key=key, raw=fixtures(asset=ASSET)[key]).lazy()

    assert _failed(data=built, key=key) == []


@pytest.mark.parametrize(
    ("column", "value", "failed"),
    [
        ("postcode", pl.lit("zz1 1aa"), (ValidatorName.TEXT_FORMAT,)),
        ("price", pl.lit(None, dtype=pl.Int64), (ValidatorName.NOT_NULL,)),
        ("price", pl.lit(-1, dtype=pl.Int64), (ValidatorName.VALUE_RANGE,)),
        # The fixture's only January sale moved, so its year lacks January too
        (
            "date",
            pl.date(2025, 1, 2),
            (ValidatorName.NOT_IN_THE_FUTURE, ValidatorName.NO_DATE_GAPS),
        ),
        ("old_new", pl.lit("rebuilt"), (ValidatorName.ALLOWED_VALUES,)),
    ],
    ids=[
        "a lower-case postcode",
        "no price",
        "a negative price",
        "a future sale",
        "a code",
    ],
)
def test_a_corrupted_land_registry_key_is_caught(
    column: str, value: pl.Expr, failed: tuple[ValidatorName, ...]
) -> None:
    built = collected(asset=ASSET, key="2024", raw=fixtures(asset=ASSET)["2024"]).lazy()
    first = pl.int_range(pl.len()) == 0
    corrupted = built.with_columns(
        pl.when(first).then(value).otherwise(pl.col(column)).alias(column)
    )

    assert _failed(data=corrupted, key="2024") == [(name, column) for name in failed]


@pytest.mark.parametrize(
    "dropped",
    [
        pytest.param((1,), id="january"),
        pytest.param((6,), id="june"),
        pytest.param((12,), id="december"),
        pytest.param(range(1, 7), id="the first half"),
        pytest.param(range(7, 13), id="the second half"),
    ],
)
def test_a_land_registry_year_missing_a_month_is_caught(
    dropped: tuple[int, ...] | range,
) -> None:
    built = collected(asset=ASSET, key="2024", raw=fixtures(asset=ASSET)["2024"]).lazy()
    without = built.filter(~pl.col("date").dt.month().is_in(list(dropped)))

    assert _failed(data=without, key="2024") == [(ValidatorName.NO_DATE_GAPS, "date")]


def test_a_table_whose_source_repeats_keys_is_judged_as_it_is_built() -> None:
    # Its key with each row's repeat, and the two columns its build adds
    table = Table(
        primary_key=("quarter",),
        repeats_keys=True,
        columns={
            "quarter": Column(dtype=DType.STR),
            "visits": Column(dtype=DType.I64),
        },
    )

    assert table_validators(table=table, keys=None) == (
        ColumnsMatch(columns=("quarter", "visits", REPEAT, DUPLICATE)),
        PrimaryKeyUnique(columns=("quarter", REPEAT)),
        PrimaryKeyNotNull(columns=("quarter", REPEAT)),
        _text(name="quarter"),
        ColumnType(column="visits", dtype=DType.I64),
        ColumnType(column=REPEAT, dtype=DType.I64),
        ColumnType(column=DUPLICATE, dtype=DType.BOOL),
    )


def test_bounds_attach_their_statistics_with_the_bounds_alone() -> None:
    table = Table(
        primary_key=("sale_id",),
        columns={
            "sale_id": Column(dtype=DType.STR),
            "price": Column(
                dtype=DType.I64, bounds=dict.fromkeys(BoundStatistic, (1, 9))
            ),
        },
    )

    assert table_validators(table=table, keys=None)[-7:] == tuple(
        statistic(
            column="price",
            low=1,
            high=9,
            max_change=None,
            change=None,
            minimum_baseline=None,
        )
        for statistic in (
            Mean,
            StandardDeviation,
            Skew,
            Kurtosis,
            Minimum,
            Maximum,
            Median,
        )
    )


def test_suites_and_shared_labels_attach_their_validators() -> None:
    table = Table(
        primary_key=("sale_id",),
        columns={
            "sale_id": Column(
                dtype=DType.STR, map={"A": "kept", "B": "kept", "C": "lost"}
            ),
            "sold_on": Column(dtype=DType.DATE, kind=ColumnKind.EVENT_DATE),
        },
        suites=(Suite.MONTHLY_SERIES,),
    )

    validators = table_validators(table=table, keys=None)

    assert AllowedValues(column="sale_id", allowed=("kept", "lost")) in validators
    assert validators[-1:] == (NoDateGaps(column="sold_on", interval=Interval.MONTH),)
