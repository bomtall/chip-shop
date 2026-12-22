from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from fryer.run.judgement import Judgement
from fryer.run.nearest import nearest_first
from fryer.store.interface import KeyRef
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profile_rows import profile_of
from fryer.validate.profiler import profile_data
from fryer.validate.validator import Baseline

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import Key, Keys, Table
    from fryer.core.ids import ContentHash
    from fryer.store.disk import DiskStore
    from fryer.store.ledger_export import ProfileRow
    from fryer.validate.profile import Profile
    from fryer.validate.validator import Subject

# How many other keys of an asset a key is compared with, as the plan's last
# twelve months are for a monthly asset
NEIGHBOURS = 12


@dataclass(kw_only=True)
class StoredProfiles:
    # The profiles the ledger holds, by content, read back only when asked for
    _rows: dict[ContentHash, list[ProfileRow]] = field(default_factory=dict, init=False)
    _read: dict[ContentHash, Profile] = field(default_factory=dict, init=False)

    def add(self, *, rows: Sequence[ProfileRow]) -> None:
        for row in rows:
            self._rows.setdefault(row.content_hash, []).append(row)

    def get(self, *, content: ContentHash) -> Profile | None:
        if content not in self._rows:
            return None
        if content not in self._read:
            self._read[content] = profile_of(rows=self._rows[content])
        return self._read[content]


def baseline_of(
    *,
    ref: KeyRef,
    order: tuple[Key, ...],
    previous: ContentHash | None,
    seen: Mapping[KeyRef, ContentHash],
    profiles: StoredProfiles,
) -> Baseline:
    """Give what a key is compared with, as far as the ledger holds profiles.

    The previous version is the one readers see now; the neighbours are the
    asset's nearest other keys that readers will see once the run publishes.
    """
    stored = {
        each.key: profile
        for each, content in seen.items()
        if each.asset == ref.asset and each.key != ref.key and each.key in order
        for profile in (profiles.get(content=content),)
        if profile is not None
    }
    nearest = nearest_first(order=order, key=ref.key, among=stored)[:NEIGHBOURS]
    return Baseline(
        previous=None if previous is None else profiles.get(content=previous),
        neighbours=tuple(stored[key] for key in nearest),
    )


def profile_key(*, store: DiskStore, table: Table, content: ContentHash) -> Profile:
    # Profiled from the object as stored, so a profile describes what was kept
    return profile_data(
        data=store.scan_object(content=content),
        identifiers=identifier_columns(table=table),
    )


def judge_key(
    *, table: Table, keys: Keys | None, subject: Subject, content: ContentHash
) -> Judgement:
    """Judge a built key by every validator its table's declaration attaches."""
    return Judgement(
        ref=KeyRef(asset=subject.asset, key=subject.key),
        content_hash=content,
        checks=tuple(
            validator.check(subject=subject)
            for validator in table_validators(table=table, keys=keys)
        ),
    )
