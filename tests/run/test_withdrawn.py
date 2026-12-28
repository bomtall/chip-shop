import pytest
from pydantic import ValidationError

from fryer.core.ids import ContentHash, DataId, RunId
from fryer.run.output import RollbackOutput, Withdrawn
from fryer.run.withdrawn import rejected_back, rejections, withdrawn_keys
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionRow, VersionStatus
from tests.run.sample_output import sample_rollback

SALES_2024 = KeyRef(asset="example.sales", key="2024")
SALES_2025 = KeyRef(asset="example.sales", key="2025")
OLD, NEW, NEWER = (ContentHash(each * 64) for each in "abc")


def _version(*, ref: KeyRef, content: ContentHash, status: VersionStatus) -> VersionRow:
    return VersionRow(
        run=RunId("20261011T020000Z-4f2a"),
        asset=ref.asset,
        key=ref.key,
        content_hash=content,
        data_id=DataId("d" * 64),
        code_hash="1" * 64,
        config_hash="2" * 64,
        environment_hash="3" * 64,
        inputs_hash="4" * 64,
        bytes=1,
        status=status,
    )


def test_a_key_published_since_is_withdrawn_with_nothing_restored() -> None:
    gone = withdrawn_keys(
        before={SALES_2024: NEW, SALES_2025: NEW},
        after={SALES_2024: OLD},
        versions=[
            _version(ref=SALES_2025, content=NEW, status=VersionStatus.PUBLISHED)
        ],
    )

    assert gone == (
        Withdrawn(
            asset=SALES_2024.asset,
            key="2024",
            withdrawn=NEW,
            restored=OLD,
            rejected=False,
        ),
        Withdrawn(
            asset=SALES_2025.asset,
            key="2025",
            withdrawn=NEW,
            restored=None,
            rejected=True,
        ),
    )


def test_every_version_holding_what_was_withdrawn_is_rejected_once() -> None:
    pending = _version(ref=SALES_2024, content=NEW, status=VersionStatus.PENDING)
    held = _version(ref=SALES_2024, content=NEW, status=VersionStatus.HELD)
    already = _version(ref=SALES_2024, content=NEW, status=VersionStatus.REJECTED)
    kept = _version(ref=SALES_2024, content=OLD, status=VersionStatus.PUBLISHED)
    other = _version(ref=SALES_2025, content=NEW, status=VersionStatus.PUBLISHED)
    gone = withdrawn_keys(
        before={SALES_2024: NEW}, after={SALES_2024: OLD}, versions=[pending]
    )

    assert rejections(
        withdrawn=gone, versions=[pending, held, already, kept, other]
    ) == [pending, held]


def test_what_a_rollback_withdrew_is_named_if_another_would_restore_it() -> None:
    rejected = _version(ref=SALES_2024, content=NEW, status=VersionStatus.REJECTED)
    published = _version(ref=SALES_2025, content=NEWER, status=VersionStatus.PUBLISHED)

    again = rejected_back(
        before={SALES_2024: OLD},
        after={SALES_2024: NEW, SALES_2025: NEWER},
        versions=[rejected, published],
    )

    assert again == [f"example.sales 2024 {NEW}"]
    # Readers seeing it already is no rollback's doing
    assert (
        rejected_back(
            before={SALES_2024: NEW}, after={SALES_2024: NEW}, versions=[rejected]
        )
        == []
    )


def test_a_rollback_lists_each_key_it_withdrew_once() -> None:
    sample = sample_rollback()

    with pytest.raises(ValidationError) as raised:
        RollbackOutput(
            run=sample.run,
            to=sample.to,
            withdrawn=(*sample.withdrawn, *sample.withdrawn),
        )

    assert "withdrawn lists land_registry.price_paid 2025 more than once" in str(
        raised.value
    )
