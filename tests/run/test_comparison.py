import polars as pl
import pytest

from fryer.core.ids import ContentHash, DataId
from fryer.run.comparison import (
    ColumnChange,
    ColumnDifference,
    ColumnSummary,
    Comparison,
    comparisons,
    described,
)
from fryer.run.judge import StoredProfiles
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import InputRow, VersionRow, VersionStatus
from fryer.validate.profile_rows import profile_rows
from fryer.validate.profiler import profile_data
from tests.run.test_attempts import FIRST, SECOND
from tests.run.test_estimates import synthetic_content, version_row
from tests.store.sample_export import synthetic_hash

SALES = "example.sales"
RAW = "raw.example.sales"
PUBLISHED = synthetic_content(label="published")
REBUILT = synthetic_content(label="rebuilt")
SALES_2024 = KeyRef(asset=SALES, key="2024")
# The data id the key is built under now
NOW = {SALES_2024: DataId(synthetic_hash(label="new"))}


def _version(
    *, key: str, content: ContentHash, label: str, status: VersionStatus
) -> VersionRow:
    return version_row(key=key, content=content, size=100).model_copy(
        update={
            "run": SECOND if status == VersionStatus.PENDING else FIRST,
            "data_id": DataId(synthetic_hash(label=label)),
            "status": status,
        }
    )


def _input(*, label: str, raw: str) -> InputRow:
    return InputRow(
        data_id=DataId(synthetic_hash(label=label)),
        input_asset=RAW,
        input_key="2024",
        input_content_hash=synthetic_content(label=raw),
    )


def _profiles(*, frames: dict[ContentHash, pl.DataFrame]) -> StoredProfiles:
    profiles = StoredProfiles()
    for content, frame in frames.items():
        profile = profile_data(data=frame.lazy(), identifiers=frozenset())
        profiles.add(rows=profile_rows(content=content, profile=profile))
    return profiles


def test_each_current_pending_version_of_a_key_readers_see_is_compared() -> None:
    versions = (
        _version(
            key="2024", content=PUBLISHED, label="old", status=VersionStatus.PUBLISHED
        ),
        _version(
            key="2024", content=REBUILT, label="new", status=VersionStatus.PENDING
        ),
        # Held, so not waiting for promotion
        _version(
            key="2024",
            content=synthetic_content(label="held"),
            label="held",
            status=VersionStatus.HELD,
        ),
        # Rebuilt by an earlier change, which a later one superseded, so it is
        # never promoted
        _version(
            key="2024",
            content=synthetic_content(label="superseded"),
            label="superseded",
            status=VersionStatus.PENDING,
        ),
        # Readers see nothing under it, so there is nothing to compare with
        _version(
            key="2025",
            content=synthetic_content(label="new key"),
            label="new key",
            status=VersionStatus.PENDING,
        ),
    )
    profiles = _profiles(
        frames={
            PUBLISHED: pl.DataFrame(
                {
                    "price": [100.0, 200.0, 300.0],
                    "town": ["a", "b", None],
                    "gone": [1.0, 2.0, 3.0],
                }
            ),
            REBUILT: pl.DataFrame(
                {
                    "price": [100.0, 200.0, 300.0, 400.0],
                    "town": ["a", "b", None, None],
                    "added": [True, False, True, False],
                }
            ),
        }
    )

    (compared,) = comparisons(
        versions=versions,
        inputs=(_input(label="old", raw="raw"), _input(label="new", raw="raw")),
        snapshot={SALES_2024: PUBLISHED},
        current=NOW,
        profiles=profiles,
    )

    assert compared.run == SECOND
    assert (compared.published, compared.rebuilt) == (PUBLISHED, REBUILT)
    assert not compared.identical()
    assert compared.same_inputs
    assert (compared.rows_before, compared.rows_after) == (3, 4)
    assert [(each.column_name, each.change()) for each in compared.columns] == [
        ("price", ColumnChange.CHANGED),
        ("town", ColumnChange.CHANGED),
        ("added", ColumnChange.ADDED),
        ("gone", ColumnChange.REMOVED),
    ]
    assert described(comparison=compared) == (
        "1 more row; price: mean up 25.0%; town: 1 more null; added added; gone removed"
    )


def test_a_rebuild_from_other_inputs_or_unprofiled_content_says_so() -> None:
    versions = (
        _version(
            key="2024", content=PUBLISHED, label="old", status=VersionStatus.PUBLISHED
        ),
        _version(
            key="2024", content=REBUILT, label="new", status=VersionStatus.PENDING
        ),
    )

    (compared,) = comparisons(
        versions=versions,
        inputs=(_input(label="old", raw="raw"), _input(label="new", raw="raw again")),
        snapshot={SALES_2024: PUBLISHED},
        current=NOW,
        profiles=StoredProfiles(),
    )

    assert not compared.same_inputs
    assert (compared.rows_before, compared.rows_after, compared.columns) == (
        None,
        None,
        (),
    )
    assert described(comparison=compared) == (
        "row counts not known; read other inputs than the published version"
    )


def _summary(*, nulls: int, mean: float | None) -> ColumnSummary:
    return ColumnSummary(null_count=nulls, mean=mean)


@pytest.mark.parametrize(
    ("before", "after", "told"),
    [
        (
            _summary(nulls=0, mean=200.0),
            _summary(nulls=0, mean=150.0),
            "mean down 25.0%",
        ),
        (
            _summary(nulls=0, mean=0.0),
            _summary(nulls=0, mean=2.5),
            "mean from 0 to 2.5",
        ),
        (
            _summary(nulls=4, mean=None),
            _summary(nulls=1, mean=3.0),
            "mean from none to 3, 3 fewer nulls",
        ),
        (_summary(nulls=1, mean=None), _summary(nulls=1, mean=None), "changed"),
    ],
)
def test_a_changed_column_is_told_by_its_mean_and_nulls(
    before: ColumnSummary, after: ColumnSummary, told: str
) -> None:
    compared = Comparison(
        asset=SALES,
        key="2024",
        run=SECOND,
        data_id=DataId(synthetic_hash(label="new")),
        published=PUBLISHED,
        rebuilt=REBUILT,
        same_inputs=True,
        rows_before=5,
        rows_after=3,
        columns=(ColumnDifference(column_name="price", before=before, after=after),),
    )

    assert described(comparison=compared) == f"2 fewer rows; price: {told}"


def test_the_same_content_is_identical() -> None:
    compared = Comparison(
        asset=SALES,
        key="2024",
        run=SECOND,
        data_id=DataId(synthetic_hash(label="new")),
        published=PUBLISHED,
        rebuilt=PUBLISHED,
        same_inputs=True,
        rows_before=5,
        rows_after=5,
        columns=(),
    )

    assert compared.identical()
    assert described(comparison=compared) == "the same content"


def test_as_many_rows_is_said() -> None:
    compared = Comparison(
        asset=SALES,
        key="2024",
        run=SECOND,
        data_id=DataId(synthetic_hash(label="new")),
        published=PUBLISHED,
        rebuilt=REBUILT,
        same_inputs=True,
        rows_before=5,
        rows_after=5,
        columns=(),
    )

    assert described(comparison=compared) == "as many rows"
