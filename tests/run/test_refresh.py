from typing import TYPE_CHECKING

from fryer.core.keys import ALL_KEY
from fryer.run.planner import plan
from fryer.run.refresh import refreshed
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome
from tests.run.test_attempts import SECOND, step_row
from tests.run.test_planner import (
    CHANGED,
    HASHES,
    PLANNED_AT,
    RAW,
    SALES,
    SUMMARY,
    YEARS,
    _built,
    _expected,
    _without,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.run.planner import AssetHashes, Holdings

RAW_2025 = KeyRef(asset=RAW, key="2025")
SALES_2025 = KeyRef(asset=SALES, key="2025")
SUMMARY_ALL = KeyRef(asset=SUMMARY, key=ALL_KEY)
WHY = "synthetic reason"


def _refreshed(
    *,
    years: tuple[str, ...],
    hashes: Mapping[AssetName, AssetHashes],
    holdings: Holdings,
    changed: Mapping[KeyRef, str],
) -> frozenset[KeyRef]:
    expected = _expected(years=years)
    return refreshed(
        plan=plan(
            planned_at=PLANNED_AT,
            expected=expected,
            hashes=hashes,
            holdings=holdings,
            unoffered=frozenset(),
            changed=changed,
        ),
        expected=expected,
        hashes=hashes,
        holdings=holdings,
    )


def test_a_changed_raw_file_refreshes_exactly_what_reads_it() -> None:
    found = _refreshed(
        years=YEARS,
        hashes=HASHES,
        holdings=_built(years=YEARS),
        changed={RAW_2025: WHY},
    )

    assert found == {RAW_2025, SALES_2025, SUMMARY_ALL}


def test_nothing_changed_is_nothing_refreshed() -> None:
    assert not _refreshed(
        years=YEARS, hashes=HASHES, holdings=_built(years=YEARS), changed={}
    )


def test_a_code_change_waits_for_promotion_and_so_does_what_reads_it() -> None:
    # The raw file changed too, but the table is built by other code now
    found = _refreshed(
        years=YEARS,
        hashes=CHANGED,
        holdings=_built(years=YEARS),
        changed={RAW_2025: WHY},
    )

    assert found == {RAW_2025}


def test_a_failed_rebuild_of_new_data_is_refreshed_again() -> None:
    # The changed file was fetched and published, and its table key then failed
    holdings = _built(years=YEARS)
    revised = {**holdings.snapshot, RAW_2025: holdings.snapshot[SALES_2025]}
    failed = step_row(
        run=SECOND,
        action=StepAction.BUILD,
        asset=SALES,
        key="2025",
        outcome=StepOutcome.FAILED,
    )

    found = _refreshed(
        years=YEARS,
        hashes=HASHES,
        holdings=holdings.model_copy(update={"snapshot": revised, "steps": (failed,)}),
        changed={},
    )

    assert found == {SALES_2025, SUMMARY_ALL}


def test_a_new_year_upstream_refreshes_what_reads_every_year() -> None:
    years = (*YEARS, "2026")
    new = {KeyRef(asset=RAW, key="2026"), KeyRef(asset=SALES, key="2026")}

    found = _refreshed(
        years=years,
        hashes=HASHES,
        holdings=_without(holdings=_built(years=years), refs=new),
        changed={},
    )

    # The new keys are missing, which a run works anyway
    assert found == {SUMMARY_ALL}


def test_new_data_is_no_refresh_while_another_key_of_its_asset_is_of_old_logic() -> (
    None
):
    # 2025 came out of a rebuild by the new code as readers see it, 2024 not
    holdings = _built(years=YEARS)
    rebuilt = next(
        version.model_copy(update=CHANGED[SALES].model_dump())
        for version in holdings.versions
        if KeyRef(asset=version.asset, key=version.key) == SALES_2025
    )

    found = _refreshed(
        years=YEARS,
        hashes=CHANGED,
        holdings=holdings.model_copy(
            update={"versions": (*holdings.versions, rebuilt)}
        ),
        changed={RAW_2025: WHY},
    )

    # Built by the new code, 2025 would be new logic beside 2024's old
    assert found == {RAW_2025}
