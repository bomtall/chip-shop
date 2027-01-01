from typing import TYPE_CHECKING

import polars as pl

from fryer.run.output import KeyState, PlannedKey, PlanOutput
from fryer.store.ledger_export import ProfileRow, Table
from fryer.validate.profile_rows import profile_rows
from fryer.validate.profiler import profile_data
from tests.store.sample_export import (
    RAW,
    SALES,
    SALES_2024,
    SALES_2025,
    SECOND,
    sample_rows,
    sample_time,
)
from tests.ui.space import exported_space

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.ids import ContentHash

# Invented sales: 2024's three, one with no price and one with no postcode,
# and 2025's two, which hold a street in place of a postcode, so only the
# price is a column of both
SALES_2024_DATA = pl.DataFrame(
    {
        "price": [250_000, None, 180_000],
        "postcode": ["AB1 2CD", "ZZ9 9ZZ", None],
    }
)
SALES_2025_DATA = pl.DataFrame(
    {"price": [300_000, 410_000], "street": [None, "Synthetic Road"]}
)
PLANNED = PlanOutput(
    planned_at=sample_time(day=3, minute=0),
    keys=(
        PlannedKey(
            asset=RAW,
            key="2024",
            state=KeyState.CURRENT,
            reason="up to date",
            estimated_bytes=None,
        ),
        PlannedKey(
            asset=SALES,
            key="2024",
            state=KeyState.CURRENT,
            reason="up to date",
            estimated_bytes=None,
        ),
        PlannedKey(
            asset=SALES,
            key="2026",
            state=KeyState.MISSING,
            reason="not built yet",
            estimated_bytes=None,
        ),
    ),
)


def _profiled(*, content: ContentHash, data: pl.DataFrame) -> tuple[ProfileRow, ...]:
    # Stored as a run stores what it judged
    return profile_rows(
        content=content,
        profile=profile_data(data=data.lazy(), identifiers=frozenset()),
    )


def asset_space(*, folder: Path) -> Path:
    # The sample export, its invented profiles in place of ones a run would
    # store
    return _space(
        folder=folder,
        profiles=[
            *_profiled(content=SALES_2024, data=SALES_2024_DATA),
            *_profiled(content=SALES_2025, data=SALES_2025_DATA),
        ],
    )


def unreadable_space(*, folder: Path) -> Path:
    # As asset_space, but 2025's stored profile holds a statistic no profile
    # holds, so it does not read back
    return _space(
        folder=folder,
        profiles=[
            *_profiled(content=SALES_2024, data=SALES_2024_DATA),
            ProfileRow(
                content_hash=SALES_2025,
                column_name="price",
                statistic="invented",
                category=None,
                value=1.0,
            ),
        ],
    )


def _space(*, folder: Path, profiles: Sequence[ProfileRow]) -> Path:
    rows = {**sample_rows(), Table.PROFILES: profiles}
    return exported_space(
        folder=folder,
        rows=[row for table in rows.values() for row in table],
        run=SECOND,
    )
