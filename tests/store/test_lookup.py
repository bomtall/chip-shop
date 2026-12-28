from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.core.ids import RunId
from fryer.read import read
from fryer.store.interface import KeyRef, StoreError
from fryer.store.lookup import ACCESS_CLASS, scan_locations
from fryer.store.manifests import Manifests
from fryer.store.objects import ObjectStore
from fryer.store.raw import RawStore

if TYPE_CHECKING:
    from pathlib import Path

SALES = "example.sales"
FIRST, SECOND = RunId("20261011T020000Z-4f2a"), RunId("20261012T020000Z-9c1d")
SCHEMA = {"year": pl.String, "price": pl.Int64}


def _rows(*rows: tuple[str, int]) -> pl.LazyFrame:
    return pl.LazyFrame(rows, schema=SCHEMA, orient="row")


PROD_2024 = _rows(("2024", 100), ("2024", 101))
PROD_2025 = _rows(("2025", 200))
MINE_2025 = _rows(("2025", 250), ("2025", 251))


def _publish(*, location: Path, run: RunId, keys: dict[str, pl.LazyFrame]) -> None:
    tree = location / ACCESS_CLASS
    objects = ObjectStore(root=tree)
    pointers = {
        KeyRef(asset=SALES, key=key): objects.put(
            table=table, primary_key=["year", "price"], digits={}
        )
        for key, table in keys.items()
    }
    Manifests(root=tree).publish(run=run, pointers=pointers)


def _scan(*, locations: list[Path], at: RunId | None) -> pl.LazyFrame:
    return scan_locations(locations=locations, asset=SALES, at=at)


def _refusal(*, locations: list[Path], at: RunId | None) -> str:
    with pytest.raises(StoreError) as raised:
        _scan(locations=locations, at=at)
    return str(raised.value)


def _spaces(*, tmp_path: Path) -> tuple[Path, Path, Path]:
    return tmp_path / "personal", tmp_path / "shared", tmp_path / "prod"


def test_a_key_in_the_write_location_shadows_the_same_key_in_a_read_location(
    tmp_path: Path,
) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024, "2025": PROD_2025})
    _publish(location=personal, run=SECOND, keys={"2025": MINE_2025})

    scanned = _scan(locations=[personal, prod], at=None)

    # 2024 is not built in the write location, so it still comes from prod
    assert_frame_equal(scanned, pl.concat([PROD_2024, MINE_2025]))


def test_read_locations_are_searched_in_order(tmp_path: Path) -> None:
    personal, shared, prod = _spaces(tmp_path=tmp_path)
    _publish(location=shared, run=FIRST, keys={"2025": MINE_2025})
    _publish(location=prod, run=SECOND, keys={"2024": PROD_2024, "2025": PROD_2025})

    in_order = _scan(locations=[personal, shared, prod], at=None)
    reversed_order = _scan(locations=[personal, prod, shared], at=None)

    assert_frame_equal(in_order, pl.concat([PROD_2024, MINE_2025]))
    assert_frame_equal(reversed_order, pl.concat([PROD_2024, PROD_2025]))


def test_an_asset_only_in_a_read_location_is_read_from_there(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024})
    # The write location has published, but not this asset
    _publish(location=personal, run=SECOND, keys={})

    assert_frame_equal(_scan(locations=[personal, prod], at=None), PROD_2024)


def test_a_pinned_read_is_exactly_that_runs_snapshot(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024})
    _publish(location=personal, run=SECOND, keys={"2024": MINE_2025, "2025": PROD_2025})

    pinned_prod = _scan(locations=[personal, prod], at=FIRST)
    pinned_personal = _scan(locations=[personal, prod], at=SECOND)

    # Nothing from the write location shadows a run pinned in prod
    assert_frame_equal(pinned_prod, PROD_2024)
    assert_frame_equal(pinned_personal, pl.concat([MINE_2025, PROD_2025]))


def test_a_pinned_read_does_not_change_when_the_run_is_published_over(
    tmp_path: Path,
) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024})

    _publish(location=prod, run=SECOND, keys={"2024": MINE_2025})

    assert_frame_equal(_scan(locations=[personal, prod], at=FIRST), PROD_2024)
    assert_frame_equal(_scan(locations=[personal, prod], at=None), MINE_2025)


def test_a_run_no_location_published_is_refused(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024})

    refusal = _refusal(locations=[personal, prod], at=SECOND)

    assert f"run {SECOND} published no snapshot in any of the 2 locations" in refusal


def test_an_asset_no_location_publishes_is_refused(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={})

    refusal = _refusal(locations=[personal, prod], at=None)

    assert f"{SALES} is published in none of the 2 locations" in refusal


def test_an_asset_a_pinned_run_did_not_publish_is_refused(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={})
    _publish(location=personal, run=SECOND, keys={"2024": PROD_2024})

    refusal = _refusal(locations=[personal, prod], at=FIRST)

    # The write location publishes it now, but a pinned read looks only at FIRST
    assert f"run {FIRST} published a snapshot without {SALES}" in refusal


def test_a_raw_asset_is_refused_as_raw(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    tree = prod / ACCESS_CLASS
    download = tmp_path / "download"
    download.write_bytes(b"year,price\n2024,100\n")
    raw = KeyRef(asset=f"raw.{SALES}", key="2024")
    content = RawStore(root=tree).put(source=download)
    Manifests(root=tree).publish(run=FIRST, pointers={raw: content})

    with pytest.raises(StoreError) as raised:
        scan_locations(locations=[personal, prod], asset=raw.asset, at=None)

    assert f"{raw.asset} is raw, so it has no table to scan" in str(raised.value)


def test_with_no_locations_nothing_is_published() -> None:
    assert "none of the 0 locations" in _refusal(locations=[], at=None)
    assert "any of the 0 locations" in _refusal(locations=[], at=FIRST)


@pytest.mark.parametrize(
    "mine",
    [
        _rows(("2025", 250)).with_columns(extra=pl.lit("x")),
        _rows(("2025", 250)).select("price", "year"),
        _rows(("2025", 250)).cast({"price": pl.String}),
    ],
    ids=["a column added", "columns reordered", "a type changed"],
)
def test_keys_built_with_different_schemas_are_refused_before_reading(
    tmp_path: Path, mine: pl.LazyFrame
) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024})
    _publish(location=personal, run=SECOND, keys={"2025": mine})

    refusal = _refusal(locations=[personal, prod], at=None)

    assert f"the keys of {SALES} do not share one schema" in refusal
    assert "2024: {'year': String, 'price': Int64}" in refusal
    assert "2025: " in refusal


def test_a_location_that_cannot_be_read_is_not_skipped(tmp_path: Path) -> None:
    personal, _, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024})
    _publish(location=personal, run=SECOND, keys={"2024": MINE_2025})

    # Skipping it would read prod's 2024 as if personal had none
    personal.chmod(0o000)
    try:
        # Not as root, which no permission stops
        with pytest.raises(PermissionError):
            list(personal.iterdir())
        with pytest.raises(PermissionError):
            _scan(locations=[personal, prod], at=None)
        with pytest.raises(PermissionError):
            _scan(locations=[personal, prod], at=FIRST)
    finally:
        personal.chmod(0o700)


def test_read_looks_where_the_settings_say(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    personal, shared, prod = _spaces(tmp_path=tmp_path)
    _publish(location=prod, run=FIRST, keys={"2024": PROD_2024, "2025": PROD_2025})
    _publish(location=personal, run=SECOND, keys={"2025": MINE_2025})
    monkeypatch.setenv("FRYER_ENV", "dev")
    monkeypatch.setenv("FRYER_PATH_WRITE", str(personal))
    monkeypatch.setenv("FRYER_PATH_READ", f"{shared}:{prod}")

    now = read(asset=SALES)
    pinned = read(asset=SALES, at=FIRST)

    assert_frame_equal(now, pl.concat([PROD_2024, MINE_2025]))
    assert_frame_equal(pinned, pl.concat([PROD_2024, PROD_2025]))
