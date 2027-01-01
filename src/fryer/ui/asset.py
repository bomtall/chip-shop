from enum import StrEnum
from typing import TYPE_CHECKING

from fryer.core.clock import UtcDatetime
from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, RunId
from fryer.run.judge import StoredProfiles
from fryer.run.status import published_at, published_snapshots
from fryer.store.exported import exported_profiles
from fryer.ui.data_graph import asset_hash
from fryer.validate.profile import ProfileError

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.run.output import PlanOutput
    from fryer.store.exported import Exported
    from fryer.validate.profile import Profile


class AssetSnapshot(FrozenModel):
    # A published snapshot that gave the asset other keys or content than the
    # one before it, with every key it then held
    run: RunId
    published_at: UtcDatetime
    # The hash of its key hashes, as the data graph shows it
    content_hash: str
    keys: dict[Key, ContentHash]
    added: tuple[Key, ...]
    changed: tuple[Key, ...]
    removed: tuple[Key, ...]


class ProfileGap(StrEnum):
    # Why a snapshot's profiles are not summed
    # A key it held has no profile stored, as raw has none
    NOT_STORED = "not stored"
    # A key's stored profile does not read back; a run fails only the keys
    # judged against it, so the page shows it, not fails
    UNREADABLE = "unreadable"


class ProfilePoint(FrozenModel):
    # The asset's stored profiles at one snapshot of its history, summed over
    # its keys, or why they are not
    run: RunId
    rows: int | ProfileGap
    # Of each column every key holds, so a column one key lacks is not
    # counted short
    nulls: dict[str, int]


def asset_names(*, plan: PlanOutput, exported: Exported) -> tuple[AssetName, ...]:
    # Every asset the next run expects keys of, and every one readers have
    # seen, even if no longer declared
    published = {entry.asset for entry in exported.snapshot_entries}
    return tuple(sorted({each.asset for each in plan.keys} | published))


def asset_history(*, exported: Exported, asset: AssetName) -> tuple[AssetSnapshot, ...]:
    # Oldest first; a snapshot that dropped every key of it, as a rollback
    # past its first publish does, is a change too
    history: list[AssetSnapshot] = []
    before: Mapping[Key, ContentHash] = {}
    for run, assets in published_snapshots(entries=exported.snapshot_entries).items():
        keys = assets.get(asset, {})
        if keys == before:
            continue
        history.append(
            AssetSnapshot(
                run=run,
                published_at=published_at(run=run, exported=exported),
                content_hash=asset_hash(asset=asset, keys=keys),
                keys=keys,
                added=tuple(sorted(keys.keys() - before.keys())),
                changed=tuple(
                    sorted(
                        key
                        for key in keys.keys() & before.keys()
                        if keys[key] != before[key]
                    )
                ),
                removed=tuple(sorted(before.keys() - keys.keys())),
            )
        )
        before = keys
    return tuple(history)


def profile_over_time(
    *, root: Path, history: tuple[AssetSnapshot, ...]
) -> tuple[ProfilePoint, ...]:
    # Read from the profiles the runs stored as they judged each key, never
    # worked out again from the data
    contents = {content for each in history for content in each.keys.values()}
    profiles = StoredProfiles()
    profiles.add(rows=exported_profiles(root=root, contents=contents))
    return tuple(
        _point(
            run=each.run,
            profiles=[
                _stored(profiles=profiles, content=content)
                for content in each.keys.values()
            ],
        )
        for each in history
    )


def _stored(*, profiles: StoredProfiles, content: ContentHash) -> Profile | ProfileGap:
    try:
        profile = profiles.get(content=content)
    except ProfileError:
        return ProfileGap.UNREADABLE
    return ProfileGap.NOT_STORED if profile is None else profile


def _point(*, run: RunId, profiles: list[Profile | ProfileGap]) -> ProfilePoint:
    gaps = {each for each in profiles if isinstance(each, ProfileGap)}
    if gaps:
        # One that does not read back is the one to look into
        gap = (
            ProfileGap.UNREADABLE
            if ProfileGap.UNREADABLE in gaps
            else ProfileGap.NOT_STORED
        )
        return ProfilePoint(run=run, rows=gap, nulls={})
    stored = [each for each in profiles if not isinstance(each, ProfileGap)]
    # In the order the first key's profile gives them; none, of no key
    first = stored[0].columns if stored else {}
    return ProfilePoint(
        run=run,
        rows=sum(each.row_count for each in stored),
        nulls={
            name: sum(each.columns[name].null_count for each in stored)
            for name in first
            if all(name in each.columns for each in stored)
        },
    )
