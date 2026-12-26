from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.declaration import RAW_PREFIX, AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash
from fryer.run.comparison import Comparison, described
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from fryer.core.ids import DataId
    from fryer.core.keys import ExpectedKey


class Move(StrEnum):
    # Every rebuilt key came out as readers see it: the new data ids are
    # recorded against the objects readers already see, and nothing changes
    ALIAS = auto()
    # Some differ, and the change was declared: the asset is published whole
    PROMOTE = auto()
    # Some differ, undeclared: readers keep what they see of the whole asset
    HOLD = auto()


class Rebuild(FrozenModel):
    # A key readers see something under, rebuilt unpublished, and how it compares
    version: VersionRow
    comparison: Comparison


class Ready(FrozenModel):
    # An asset every key readers see of which is rebuilt as it is built now and
    # passed its checks, so promotion can decide for the whole of it
    asset: AssetName
    rebuilt: tuple[Rebuild, ...]
    # Keys readers see nothing under, built with the rest and passed, which
    # move with it on a promote
    new: tuple[VersionRow, ...]


class Promotion(FrozenModel):
    asset: AssetName
    move: Move
    # Published together, in the run's one publish, so readers see all of the
    # asset as it was or all of it as it is now: on a promote, every key rebuilt
    # to other content, and every new key. Empty on an alias, whose new keys the
    # plan takes up under the run's budget as any new key, so fryer plan shows
    # them as a run works them, and on a hold
    pointers: dict[Key, ContentHash]
    # The versions rebuilt to what readers see, so nothing of theirs is written
    aliased: tuple[VersionRow, ...]
    # Why it holds, as status shows it; None for any other move
    held_because: str | None


def ready(
    *,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    compared: Sequence[Comparison],
    versions: Sequence[VersionRow],
    snapshot: Mapping[KeyRef, ContentHash],
    current: Mapping[KeyRef, DataId],
) -> tuple[Ready, ...]:
    """Give each asset with a rebuild waiting whose every key readers see is rebuilt.

    compared is what fryer.run.comparison gives of the same versions, snapshot
    and current data ids. A key readers see is rebuilt when a version waiting
    for promotion compares it, or when a version under the data id it has now
    already holds what readers see. A new key built and passed moves with the
    asset when it promotes; one not built yet, or held, holds nothing back, as
    readers see nothing of it, and is published like any new key once its asset
    has moved, as is every new key of an asset that aliases.
    """
    found: list[Ready] = []
    for asset, keys in expected.items():
        # The newest comparison of each key, should it have been rebuilt twice
        mine = {each.key: each for each in compared if each.asset == asset}
        if asset.startswith(RAW_PREFIX) or not mine:
            continue
        refs = [KeyRef(asset=asset, key=each.key) for each in keys]
        if not all(
            ref.key in mine
            or _holds(ref=ref, versions=versions, snapshot=snapshot, current=current)
            for ref in refs
            if ref in snapshot
        ):
            continue
        found.append(
            Ready(
                asset=asset,
                rebuilt=tuple(
                    Rebuild(
                        version=_version(comparison=each, versions=versions),
                        comparison=each,
                    )
                    for each in mine.values()
                ),
                new=tuple(
                    version
                    for ref in refs
                    if ref not in snapshot
                    for version in _pending(
                        ref=ref, versions=versions, now=current.get(ref)
                    )
                ),
            )
        )
    return tuple(found)


def decided(*, ready: Ready, undeclared: str | None) -> Promotion:
    """Alias, promote or hold an asset ready for it, as a whole.

    undeclared is why its change is not declared, None if it is, as
    fryer.run.declared gives it of the keys that differ.
    """
    differ = [each for each in ready.rebuilt if not each.comparison.identical()]
    if differ and undeclared is not None:
        first = differ[0].comparison
        return Promotion(
            asset=ready.asset,
            move=Move.HOLD,
            pointers={},
            aliased=(),
            held_because=(
                f"{len(differ)} of {len(ready.rebuilt)} keys rebuilt differ from"
                f" what readers see, and the change is not declared: {undeclared};"
                f" {first.key}: {described(comparison=first)}"
            ),
        )
    return Promotion(
        asset=ready.asset,
        move=Move.PROMOTE if differ else Move.ALIAS,
        pointers={
            **{each.version.key: each.version.content_hash for each in differ},
            **{each.key: each.content_hash for each in ready.new if differ},
        },
        aliased=tuple(
            each.version for each in ready.rebuilt if each.comparison.identical()
        ),
        held_because=None,
    )


def held_assets(*, steps: Iterable[StepRow]) -> dict[AssetName, StepRow]:
    # The asset holds that stand: each asset whose last promotion step held it.
    # A run records one for every asset it decides, and ends a hold whose asset
    # no longer waits for promotion, so a hold stands only while it is true
    last: dict[AssetName, StepRow] = {}
    for step in steps:
        if step.action == StepAction.PROMOTE and step.asset is not None:
            last[step.asset] = step
    return {
        asset: step for asset, step in last.items() if step.outcome == StepOutcome.HELD
    }


def _holds(
    *,
    ref: KeyRef,
    versions: Sequence[VersionRow],
    snapshot: Mapping[KeyRef, ContentHash],
    current: Mapping[KeyRef, DataId],
) -> bool:
    # Readers see what the key is built to now, whatever became of the version
    return any(
        KeyRef(asset=version.asset, key=version.key) == ref
        and version.data_id == current.get(ref)
        and version.content_hash == snapshot[ref]
        for version in versions
    )


def _pending(
    *, ref: KeyRef, versions: Sequence[VersionRow], now: DataId | None
) -> list[VersionRow]:
    # The newest version of a new key built and passed under its data id now
    found = [
        version
        for version in versions
        if KeyRef(asset=version.asset, key=version.key) == ref
        and version.status == VersionStatus.PENDING
        and version.data_id == now
    ]
    return found[-1:]


def _version(*, comparison: Comparison, versions: Sequence[VersionRow]) -> VersionRow:
    # The pending version a comparison was made of, which it names exactly
    return next(
        version
        for version in versions
        if version.status == VersionStatus.PENDING
        and (version.run, version.asset, version.key, version.data_id)
        == (comparison.run, comparison.asset, comparison.key, comparison.data_id)
        and version.content_hash == comparison.rebuilt
    )
