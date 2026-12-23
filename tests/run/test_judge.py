from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.ids import ContentHash
from fryer.run.judge import NEIGHBOURS, StoredProfiles, baseline_of
from fryer.store.interface import KeyRef
from fryer.validate.profile_rows import ProfileRowsError, profile_rows
from fryer.validate.profiler import profile_data

if TYPE_CHECKING:
    from fryer.validate.profile import Profile

ASSET = "example.sales"
ORDER = tuple(str(year) for year in range(2000, 2025))


def _content(*, key: str) -> ContentHash:
    return ContentHash(key.rjust(64, "0"))


def _profile(*, rows: int) -> Profile:
    data = pl.LazyFrame({"price": [float(row) for row in range(rows)]})
    return profile_data(data=data, identifiers=frozenset())


# Each key's profile has a row for each year since 1990, so each is told
# apart; made once, as the streaming engine may round a moment differently
# from one pass to the next
PROFILES = {key: _profile(rows=int(key) - 1990) for key in ORDER}


def _stored(*, keys: tuple[str, ...]) -> StoredProfiles:
    profiles = StoredProfiles()
    for key in keys:
        profiles.add(
            rows=profile_rows(content=_content(key=key), profile=PROFILES[key])
        )
    return profiles


def _seen(*, keys: tuple[str, ...]) -> dict[KeyRef, ContentHash]:
    return {KeyRef(asset=ASSET, key=key): _content(key=key) for key in keys}


def _years(*, profiles: tuple[Profile, ...]) -> list[int]:
    return [profile.row_count + 1990 for profile in profiles]


def test_a_profile_kept_of_content_judged_before_must_be_stored() -> None:
    profiles = _stored(keys=("2020",))

    assert profiles.kept(content=_content(key="2020")) == PROFILES["2020"]
    with pytest.raises(ProfileRowsError) as raised:
        profiles.kept(content=_content(key="2021"))
    assert _content(key="2021") in str(raised.value)


def test_a_profile_the_ledger_holds_is_read_back_once_asked_for() -> None:
    profiles = _stored(keys=("2020",))

    assert profiles.get(content=_content(key="2020")) == PROFILES["2020"]
    assert profiles.get(content=_content(key="2021")) is None
    # Read once and kept, so asking again gives the same profile
    assert profiles.get(content=_content(key="2020")) is profiles.get(
        content=_content(key="2020")
    )


def test_the_neighbours_are_the_nearest_keys_newer_first_on_a_tie() -> None:
    keys = ("2010", "2011", "2013", "2014")

    baseline = baseline_of(
        ref=KeyRef(asset=ASSET, key="2012"),
        order=ORDER,
        previous=None,
        seen=_seen(keys=keys),
        profiles=_stored(keys=keys),
    )

    assert baseline.previous is None
    assert _years(profiles=baseline.neighbours) == [2013, 2011, 2014, 2010]


def test_only_so_many_neighbours_are_compared() -> None:
    profiles = _stored(keys=ORDER)

    baseline = baseline_of(
        ref=KeyRef(asset=ASSET, key="2024"),
        order=ORDER,
        previous=None,
        seen=_seen(keys=ORDER),
        profiles=profiles,
    )

    assert _years(profiles=baseline.neighbours) == list(
        range(2023, 2023 - NEIGHBOURS, -1)
    )


def test_the_previous_version_is_what_readers_see_under_the_key() -> None:
    keys = ("2019", "2020")
    seen = _seen(keys=keys)

    baseline = baseline_of(
        ref=KeyRef(asset=ASSET, key="2020"),
        order=ORDER,
        previous=_content(key="2020"),
        seen=seen,
        profiles=_stored(keys=keys),
    )

    assert baseline.previous == PROFILES["2020"]
    # Never its own neighbour
    assert _years(profiles=baseline.neighbours) == [2019]


def test_only_keys_with_a_stored_profile_of_the_same_asset_and_order_count() -> None:
    seen = {
        **_seen(keys=("2018", "2019")),
        KeyRef(asset="example.other", key="2020"): _content(key="2020"),
        # Published once, but no longer expected
        KeyRef(asset=ASSET, key="1999"): _content(key="2000"),
    }

    baseline = baseline_of(
        ref=KeyRef(asset=ASSET, key="2021"),
        order=ORDER,
        # Published before profiles were stored
        previous=_content(key="2021"),
        seen=seen,
        profiles=_stored(keys=("2000", "2019", "2020")),
    )

    assert baseline.previous is None
    assert _years(profiles=baseline.neighbours) == [2019]
