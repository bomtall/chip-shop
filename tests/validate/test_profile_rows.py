from datetime import UTC, datetime

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.core.ids import ContentHash
from fryer.store.ledger_export import ProfileRow
from fryer.validate.profile import (
    FlagProfile,
    GeometryProfile,
    IdentifierProfile,
    Moments,
    NumberProfile,
    Profile,
    TextProfile,
    TimeProfile,
)
from fryer.validate.profile_rows import (
    ProfileRowsError,
    Statistic,
    profile_of,
    profile_rows,
)
from fryer.validate.profiler import profile_data
from fryer.validate.sketch import QuantileSketch

CONTENT = ContentHash("a" * 64)
OTHER = ContentHash("b" * 64)

EMPTY_SKETCH = QuantileSketch(
    relative_error=0.01, positive={}, negative={}, zero_count=0
)
# Every kind of column, with the values a float cannot hold exactly: extremes
# above 2 ** 53, and times to the microsecond in the last year a key can name
PROFILE = Profile(
    row_count=4,
    columns={
        "uprn": IdentifierProfile(
            count=3, null_count=1, minimum=-(2**63), maximum=2**64 - 1
        ),
        "price": NumberProfile(
            count=3,
            null_count=0,
            non_finite_count=1,
            minimum=-100.5,
            maximum=300.0,
            moments=Moments(mean=200.0, m2=20_000.0, m3=-1.5, m4=200_000_000.0),
            sketch=QuantileSketch(
                relative_error=0.01,
                positive={231: 1, 286: 1},
                negative={-3: 1},
                zero_count=0,
            ),
        ),
        "rooms": NumberProfile(
            count=0,
            null_count=4,
            non_finite_count=0,
            minimum=None,
            maximum=None,
            moments=None,
            sketch=EMPTY_SKETCH,
        ),
        "sold_at": TimeProfile(
            count=4,
            null_count=0,
            earliest=datetime(1, 1, 1, 0, 0, 0, 1, tzinfo=UTC),
            latest=datetime(9999, 12, 31, 23, 59, 59, 999_999, tzinfo=UTC),
        ),
        "never": TimeProfile(count=0, null_count=4, earliest=None, latest=None),
        "tenure": TextProfile(
            count=4,
            null_count=0,
            distinct_count=2,
            shortest=1,
            longest=1,
            counts={"F": 3, "L": 1, "U": 0},
        ),
        "none_declared": TextProfile(
            count=0,
            null_count=4,
            distinct_count=0,
            shortest=None,
            longest=None,
            counts={},
        ),
        "street": TextProfile(
            count=2,
            null_count=2,
            distinct_count=None,
            shortest=9,
            longest=14,
            counts=None,
        ),
        "new_build": FlagProfile(count=4, null_count=0, true_count=1),
        "outline": GeometryProfile(count=3, null_count=1, smallest=21, largest=93),
        "no_shape": GeometryProfile(count=0, null_count=4, smallest=None, largest=None),
    },
)


def test_a_profile_reads_back_from_its_rows_as_it_was() -> None:
    rows = profile_rows(content=CONTENT, profile=PROFILE)

    assert profile_of(rows=rows) == PROFILE
    assert {row.content_hash for row in rows} == {CONTENT}


def test_a_profile_reads_back_in_any_order_of_its_rows() -> None:
    rows = profile_rows(content=CONTENT, profile=PROFILE)

    assert profile_of(rows=rows[::-1]) == PROFILE


def test_a_stored_value_is_what_a_person_reads_and_the_remainder_makes_it_exact() -> (
    None
):
    rows = profile_rows(content=CONTENT, profile=PROFILE)
    maximum = {
        row.statistic: row.value
        for row in rows
        if row.column_name == "uprn"
        and row.statistic in {Statistic.MAXIMUM, Statistic.MAXIMUM_REMAINDER}
    }

    assert maximum == {Statistic.MAXIMUM: 2.0**64, Statistic.MAXIMUM_REMAINDER: -1.0}


def test_a_value_counted_and_a_sketch_bucket_are_named_by_their_category() -> None:
    rows = profile_rows(content=CONTENT, profile=PROFILE)
    named = {
        (row.statistic, row.category): row.value
        for row in rows
        if row.category is not None
    }

    assert named == {
        (Statistic.POSITIVE_BUCKET, "231"): 1.0,
        (Statistic.POSITIVE_BUCKET, "286"): 1.0,
        (Statistic.NEGATIVE_BUCKET, "-3"): 1.0,
        (Statistic.VALUE_COUNT, "F"): 3.0,
        (Statistic.VALUE_COUNT, "L"): 1.0,
        (Statistic.VALUE_COUNT, "U"): 0.0,
    }


SCHEMA = pl.Schema(
    {
        "uprn": pl.Int64(),
        "price": pl.Float64(),
        "sold_at": pl.Datetime("us", "UTC"),
        "street": pl.String(),
        "tenure": pl.Enum(["F", "L"]),
        "new_build": pl.Boolean(),
    }
)
ROWS = st.fixed_dictionaries(
    {
        "uprn": st.none() | st.integers(min_value=-(2**63), max_value=2**63 - 1),
        "price": st.none()
        | st.floats(min_value=-1e9, max_value=1e9)
        | st.sampled_from([float("nan"), float("inf")]),
        "sold_at": st.none() | st.datetimes(timezones=st.just(UTC)),
        "street": st.none() | st.text(alphabet="ab", max_size=3),
        "tenure": st.none() | st.sampled_from(["F", "L"]),
        "new_build": st.none() | st.booleans(),
    }
)


@given(data=st.lists(ROWS, max_size=6))
def test_a_profiled_key_reads_back_from_its_rows_as_it_was(
    data: list[dict[str, object]],
) -> None:
    profile = profile_data(
        data=pl.LazyFrame(data, schema=SCHEMA), identifiers=frozenset({"uprn"})
    )

    assert profile_of(rows=profile_rows(content=CONTENT, profile=profile)) == profile


def test_a_profile_of_no_columns_is_refused() -> None:
    with pytest.raises(ProfileRowsError) as raised:
        profile_rows(content=CONTENT, profile=Profile(row_count=3, columns={}))

    assert "has no column to keep its row count in" in str(raised.value)


@pytest.mark.parametrize(
    "contents",
    [pytest.param((), id="no rows"), pytest.param((CONTENT, OTHER), id="two objects")],
)
def test_rows_not_of_one_object_are_refused(contents: tuple[ContentHash, ...]) -> None:
    flags = FlagProfile(count=1, null_count=0, true_count=1)
    profile = Profile(row_count=1, columns={"new_build": flags})
    rows = [
        row
        for content in contents
        for row in profile_rows(content=content, profile=profile)
    ]

    with pytest.raises(ProfileRowsError) as raised:
        profile_of(rows=rows)

    assert "a stored profile is of one object" in str(raised.value)


def _stored(*, column: str) -> list[ProfileRow]:
    return [
        row
        for row in profile_rows(content=CONTENT, profile=PROFILE)
        if row.column_name == column
    ]


def _changed(
    *, rows: list[ProfileRow], statistic: Statistic, value: float | None
) -> list[ProfileRow]:
    return [
        row.model_copy(update={"value": value}) if row.statistic == statistic else row
        for row in rows
    ]


def _row(*, column: str, statistic: str, category: str | None) -> ProfileRow:
    return ProfileRow(
        content_hash=CONTENT,
        column_name=column,
        statistic=statistic,
        category=category,
        value=1.0,
    )


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        pytest.param(
            [
                *_stored(column="new_build"),
                _row(column="new_build", statistic="share", category=None),
            ],
            "new_build has a statistic 'share' no profile holds",
            id="unknown statistic",
        ),
        pytest.param(
            [
                row
                for row in _stored(column="price")
                if row.statistic != Statistic.ZERO_COUNT
            ],
            "price has no zero_count stored",
            id="missing statistic",
        ),
        pytest.param(
            _changed(
                rows=_stored(column="new_build"), statistic=Statistic.COUNT, value=None
            ),
            "new_build has no value for its count",
            id="count without a value",
        ),
        pytest.param(
            _changed(
                rows=_stored(column="new_build"), statistic=Statistic.COUNT, value=3.5
            ),
            "new_build holds 3.5 where a whole number belongs",
            id="count not whole",
        ),
        pytest.param(
            _changed(
                rows=_stored(column="uprn"),
                statistic=Statistic.MINIMUM_REMAINDER,
                value=None,
            ),
            "uprn has no value for its minimum_remainder",
            id="remainder without a value",
        ),
        pytest.param(
            [
                *_stored(column="price"),
                _row(
                    column="price", statistic=Statistic.POSITIVE_BUCKET, category="high"
                ),
            ],
            "price has a sketch bucket not named by a whole number",
            id="bucket not numbered",
        ),
        pytest.param(
            [
                *_stored(column="price"),
                _row(column="price", statistic=Statistic.TRUE_COUNT, category=None),
            ],
            "holds rows no profile writes",
            id="statistic of another kind",
        ),
        pytest.param(
            [
                *_stored(column="tenure"),
                _row(column="tenure", statistic=Statistic.COUNT, category="F"),
            ],
            "holds rows no profile writes",
            id="category where none belongs",
        ),
        pytest.param(
            _changed(
                rows=_stored(column="tenure"),
                statistic=Statistic.VALUES_COUNTED,
                value=2.0,
            ),
            "holds rows no profile writes",
            id="values counted disagree",
        ),
        pytest.param(
            _changed(
                rows=_stored(column="never"),
                statistic=Statistic.LATEST_REMAINDER,
                value=5.0,
            ),
            "holds rows no profile writes",
            id="remainder of nothing",
        ),
        pytest.param(
            [
                *_changed(
                    rows=_stored(column="new_build"),
                    statistic=Statistic.COUNT,
                    value=3.0,
                ),
                *_stored(column="street"),
            ],
            "is not a profile",
            id="row counts disagree",
        ),
    ],
)
def test_stored_rows_that_are_not_a_profile_are_refused(
    rows: list[ProfileRow], expected: str
) -> None:
    with pytest.raises(ProfileRowsError) as raised:
        profile_of(rows=rows)

    assert expected in str(raised.value)
