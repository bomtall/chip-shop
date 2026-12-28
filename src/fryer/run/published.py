from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.store.interface import KeyRef
from fryer.store.ledger_export import SnapshotEntryRow, VersionRow, VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.ids import ContentHash, RunId


@dataclass(frozen=True, kw_only=True)
class PublishRecord:
    # What the ledger records of a publish: every key of the snapshot, not
    # only the run's, nor only the graph's, and the pending versions that hold
    # what readers now see, marked published with it
    entries: list[SnapshotEntryRow]
    pending: list[VersionRow]


def publish_record(
    *,
    run: RunId,
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> PublishRecord:
    # snapshot is read back from the run's manifest, so it is what readers see
    return PublishRecord(
        entries=[
            SnapshotEntryRow(run=run, asset=ref.asset, key=ref.key, content_hash=held)
            for ref, held in snapshot.items()
        ],
        pending=[
            version
            for version in versions
            if version.status == VersionStatus.PENDING
            and snapshot.get(KeyRef(asset=version.asset, key=version.key))
            == version.content_hash
        ],
    )
