from typing import TYPE_CHECKING

from fryer.store.exported import NOTHING, exported
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionStatus
from fryer.ui.versions import DataIdPart, KeyVersion, key_versions, versioned_keys
from tests.store.sample_export import DATA_2025, FIRST, SALES, SALES_2025, sample_time
from tests.ui.promotion_rows import (
    ALIASED,
    KEY,
    PROMOTED,
    SALES_2025_REBUILT,
    THIRD,
    WAITING,
    data_id,
)
from tests.ui.test_promotion import promotion_space

if TYPE_CHECKING:
    from pathlib import Path

SALES_2025_KEY = KeyRef(asset=SALES, key="2025")
SALES_2025_VERSIONS = (
    KeyVersion(
        run=FIRST,
        started_at=sample_time(day=1, minute=0),
        data_id=DATA_2025,
        content_hash=SALES_2025,
        status=VersionStatus.PUBLISHED,
        changed=tuple(DataIdPart),
    ),
    # Rebuilt by new code, from the same raw as before
    KeyVersion(
        run=THIRD,
        started_at=sample_time(day=3, minute=0),
        data_id=data_id(label="sales 2025 rebuilt"),
        content_hash=SALES_2025_REBUILT,
        status=VersionStatus.PENDING,
        changed=(DataIdPart.CODE, DataIdPart.INPUTS),
    ),
)


def test_a_key_shows_its_versions_over_time_and_what_changed_in_each(
    tmp_path: Path,
) -> None:
    known = exported(root=promotion_space(folder=tmp_path))

    assert key_versions(exported=known, ref=SALES_2025_KEY) == SALES_2025_VERSIONS


def test_every_key_a_version_is_recorded_of_can_be_picked(tmp_path: Path) -> None:
    known = exported(root=promotion_space(folder=tmp_path))

    assert versioned_keys(exported=known) == (
        KeyRef(asset=ALIASED, key=KEY),
        KeyRef(asset=ALIASED, key="2025"),
        KeyRef(asset=PROMOTED, key=KEY),
        KeyRef(asset=WAITING, key=KEY),
        KeyRef(asset=SALES, key="2024"),
        SALES_2025_KEY,
    )


def test_a_space_with_no_version_has_no_key_to_pick() -> None:
    assert versioned_keys(exported=NOTHING) == ()
