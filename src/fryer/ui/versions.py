from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.clock import UtcDatetime
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, DataId, RunId
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionStatus

if TYPE_CHECKING:
    from fryer.store.exported import Exported
    from fryer.store.ledger_export import VersionRow


class DataIdPart(StrEnum):
    # The four parts a data id hashes, as a version records them: the logic
    # parts of fryer.run.output.LogicPart, which a StrEnum cannot extend, and
    # the inputs, which are data
    CODE = auto()
    CONFIG = auto()
    ENVIRONMENT = auto()
    INPUTS = auto()


class KeyVersion(FrozenModel):
    run: RunId
    # When the run that recorded it started, as a run is recorded as it begins
    started_at: UtcDatetime
    data_id: DataId
    content_hash: ContentHash
    status: VersionStatus
    # The parts of its data id that differ from the version before; every
    # part for the first, as nothing came before it
    changed: tuple[DataIdPart, ...]


def versioned_keys(*, exported: Exported) -> tuple[KeyRef, ...]:
    # Every key a version is recorded of, by asset and key
    found = {KeyRef(asset=each.asset, key=each.key) for each in exported.versions}
    return tuple(sorted(found, key=lambda ref: (ref.asset, ref.key)))


def key_versions(*, exported: Exported, ref: KeyRef) -> tuple[KeyVersion, ...]:
    # Oldest first, as the ledger recorded them
    started = {run.run: run.started_at for run in exported.runs}
    mine = [
        each
        for each in exported.versions
        if KeyRef(asset=each.asset, key=each.key) == ref
    ]
    return tuple(
        KeyVersion(
            run=version.run,
            started_at=started[version.run],
            data_id=version.data_id,
            content_hash=version.content_hash,
            status=version.status,
            changed=_changed(
                before=mine[index - 1] if index else None, version=version
            ),
        )
        for index, version in enumerate(mine)
    )


def _changed(
    *, before: VersionRow | None, version: VersionRow
) -> tuple[DataIdPart, ...]:
    return tuple(
        part
        for part in DataIdPart
        if before is None
        or data_id_parts(version=before)[part] != data_id_parts(version=version)[part]
    )


def data_id_parts(*, version: VersionRow) -> dict[DataIdPart, str]:
    return {
        DataIdPart.CODE: version.code_hash,
        DataIdPart.CONFIG: version.config_hash,
        DataIdPart.ENVIRONMENT: version.environment_hash,
        DataIdPart.INPUTS: version.inputs_hash,
    }
