from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from fryer.run.judgement import Judgement
from fryer.run.nearest import nearest_first
from fryer.store.interface import KeyRef
from fryer.validate.kinds import identifier_columns
from fryer.validate.profile_rows import ProfileRowsError, profile_of
from fryer.validate.profiler import profile_data
from fryer.validate.rejudge import waive
from fryer.validate.validator import Baseline

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import Key, Table
    from fryer.core.ids import ContentHash
    from fryer.store.disk import DiskStore
    from fryer.store.ledger_export import ProfileRow
    from fryer.validate.profile import Profile
    from fryer.validate.validator import Subject, Validator
    from fryer.validate.waiver import Waiver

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

    def kept(self, *, content: ContentHash) -> Profile:
        # Of content judged before, whose profile was recorded as it was judged
        profile = self.get(content=content)
        if profile is None:
            msg = f"no profile of {content} is stored, though it was judged"
            raise ProfileRowsError(msg)
        return profile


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
    *,
    validators: Sequence[Validator],
    subject: Subject,
    content: ContentHash,
    waivers: Sequence[Waiver],
) -> Judgement:
    """Judge a built key by the validators its table's declaration attaches.

    A failed check that a committed waiver excuses does not hold the key, so
    content built again as it was waived is released by the same waiver.
    """
    ref = KeyRef(asset=subject.asset, key=subject.key)
    checks = tuple(validator.check(subject=subject) for validator in validators)
    ruling = waive(ref=ref, content_hash=content, checks=checks, waivers=waivers)
    return Judgement(ref=ref, content_hash=content, checks=checks, waived=ruling.waived)
