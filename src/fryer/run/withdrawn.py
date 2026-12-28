from typing import TYPE_CHECKING

from fryer.run.output import Withdrawn
from fryer.run.published import publish_record
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionRow, VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.ids import ContentHash, RunId
    from fryer.store.disk import DiskStore
    from fryer.store.ledger import Ledger
    from fryer.store.ledger_export import StepRow


def withdrawn_keys(
    *,
    before: Mapping[KeyRef, ContentHash],
    after: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> tuple[Withdrawn, ...]:
    # Each key whose content readers saw before a rollback and no longer see,
    # by name; a key the earlier snapshot gives back withdraws nothing
    return tuple(
        Withdrawn(
            asset=ref.asset,
            key=ref.key,
            withdrawn=before[ref],
            restored=after.get(ref),
            rejected=any(
                _holds(version=version, ref=ref, content=before[ref])
                for version in versions
            ),
        )
        for ref in sorted(before, key=lambda ref: (ref.asset, ref.key))
        if after.get(ref) != before[ref]
    )


def rejections(
    *, withdrawn: Sequence[Withdrawn], versions: Sequence[VersionRow]
) -> list[VersionRow]:
    # Every version holding what was withdrawn, whatever its data id or status:
    # one pending or aliased under the data id the key has now would otherwise
    # be taken up and published again, and a held one released by a waiver
    return [
        version
        for version in versions
        if version.status != VersionStatus.REJECTED
        and any(
            _holds(
                version=version,
                ref=KeyRef(asset=each.asset, key=each.key),
                content=each.withdrawn,
            )
            for each in withdrawn
        )
    ]


def record_rollback(
    *,
    ledger: Ledger,
    store: DiskStore,
    run: RunId,
    before: Mapping[KeyRef, ContentHash],
    step: StepRow,
) -> tuple[Withdrawn, ...]:
    # Recorded as any publish is, read back from the manifest, with what it
    # withdrew rejected in the same transaction: by the rollback once current
    # is swapped, or by the next run, if it was killed before it could be
    after = store.snapshot(at=run)
    versions = ledger.read(row_type=VersionRow)
    gone = withdrawn_keys(before=before, after=after, versions=versions)
    record = publish_record(run=run, snapshot=after, versions=versions)
    ledger.record_rolled_back(
        rows=[*record.entries, step],
        published=record.pending,
        rejected=rejections(withdrawn=gone, versions=versions),
    )
    return gone


def rejected_back(
    *,
    before: Mapping[KeyRef, ContentHash],
    after: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> list[str]:
    # What a rollback to after would give readers again that a rollback
    # withdrew, as a person reads it, so it is refused rather than published
    return [
        f"{ref.asset} {ref.key} {content}"
        for ref, content in after.items()
        if before.get(ref) != content
        and any(
            version.status == VersionStatus.REJECTED
            and _holds(version=version, ref=ref, content=content)
            for version in versions
        )
    ]


def _holds(*, version: VersionRow, ref: KeyRef, content: ContentHash) -> bool:
    return (
        KeyRef(asset=version.asset, key=version.key) == ref
        and version.content_hash == content
    )
