from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, DataId, RunId
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionStatus
from fryer.validate.profile import NumberProfile

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.run.judge import StoredProfiles
    from fryer.store.ledger_export import InputRow, VersionRow
    from fryer.validate.profile import ColumnProfile, Profile


class ColumnChange(StrEnum):
    ADDED = auto()
    REMOVED = auto()
    # In both, profiled differently
    CHANGED = auto()


class ColumnSummary(FrozenModel):
    # What a person is told of one column of one version
    null_count: int
    # A number column's mean; None for any other, or one with no finite values
    mean: float | None


class ColumnDifference(FrozenModel):
    column_name: str
    # None where the column is not in that version
    before: ColumnSummary | None
    after: ColumnSummary | None

    def change(self) -> ColumnChange:
        if self.before is None:
            return ColumnChange.ADDED
        if self.after is None:
            return ColumnChange.REMOVED
        return ColumnChange.CHANGED


class Comparison(FrozenModel):
    # A key rebuilt unpublished, against what readers see under it, for
    # promotion to decide by (step 7.3) and a person to read
    asset: AssetName
    key: Key
    # The run that rebuilt it, and the data id it was rebuilt under
    run: RunId
    data_id: DataId
    published: ContentHash
    rebuilt: ContentHash
    # Whether it read what the published version was built from, so that a
    # difference is of logic alone and not of data that moved since
    same_inputs: bool
    # None where no profile of that content is stored
    rows_before: int | None
    rows_after: int | None
    # Only the columns that differ
    columns: tuple[ColumnDifference, ...]

    def identical(self) -> bool:
        return self.rebuilt == self.published


def comparisons(
    *,
    versions: Sequence[VersionRow],
    inputs: Sequence[InputRow],
    snapshot: Mapping[KeyRef, ContentHash],
    current: Mapping[KeyRef, DataId],
    profiles: StoredProfiles,
) -> tuple[Comparison, ...]:
    """Compare every version waiting for promotion with what readers see.

    That is each pending version of a key readers see something under, as the
    ledger and the snapshot hold them, in the order the versions were built,
    under the data id the key has now, as fryer.run.awaiting.current_data_ids
    gives it: one a later change superseded is never promoted, so not compared.
    """
    read: dict[DataId, set[tuple[AssetName, Key, ContentHash]]] = {}
    for each in inputs:
        read.setdefault(each.data_id, set()).add(
            (each.input_asset, each.input_key, each.input_content_hash)
        )
    found: list[Comparison] = []
    for version in versions:
        ref = KeyRef(asset=version.asset, key=version.key)
        if (
            version.status != VersionStatus.PENDING
            or ref not in snapshot
            or version.data_id != current.get(ref)
        ):
            continue
        published = snapshot[ref]
        before = profiles.get(content=published)
        after = profiles.get(content=version.content_hash)
        found.append(
            Comparison(
                asset=version.asset,
                key=version.key,
                run=version.run,
                data_id=version.data_id,
                published=published,
                rebuilt=version.content_hash,
                same_inputs=any(
                    read.get(each.data_id) == read.get(version.data_id)
                    for each in versions
                    if KeyRef(asset=each.asset, key=each.key) == ref
                    and each.content_hash == published
                ),
                rows_before=None if before is None else before.row_count,
                rows_after=None if after is None else after.row_count,
                columns=_columns(before=before, after=after),
            )
        )
    return tuple(found)


def described(*, comparison: Comparison) -> str:
    # In plain terms, as the promotion report shows it: 41 more rows; price:
    # mean up 0.3%
    if comparison.identical():
        return "the same content"
    parts = [_rows(before=comparison.rows_before, after=comparison.rows_after)]
    parts += [_column(difference=each) for each in comparison.columns]
    if not comparison.same_inputs:
        parts.append("read other inputs than the published version")
    return "; ".join(parts)


def _columns(
    *, before: Profile | None, after: Profile | None
) -> tuple[ColumnDifference, ...]:
    # Nothing to tell where either profile is missing
    if before is None or after is None:
        return ()
    names = [
        *after.columns,
        *(name for name in before.columns if name not in after.columns),
    ]
    return tuple(
        ColumnDifference(
            column_name=name,
            before=_summary(column=before.columns.get(name)),
            after=_summary(column=after.columns.get(name)),
        )
        for name in names
        if before.columns.get(name) != after.columns.get(name)
    )


def _summary(*, column: ColumnProfile | None) -> ColumnSummary | None:
    if column is None:
        return None
    mean = (
        column.moments.mean
        if isinstance(column, NumberProfile) and column.moments is not None
        else None
    )
    return ColumnSummary(null_count=column.null_count, mean=mean)


def _rows(*, before: int | None, after: int | None) -> str:
    if before is None or after is None:
        return "row counts not known"
    if after == before:
        return "as many rows"
    return _more(before=before, after=after, noun="row")


def _column(*, difference: ColumnDifference) -> str:
    name = difference.column_name
    before, after = difference.before, difference.after
    if before is None or after is None:
        return f"{name} {difference.change()}"
    told = [
        told
        for told in (
            _mean_change(before=before.mean, after=after.mean),
            _nulls_change(before=before.null_count, after=after.null_count),
        )
        if told is not None
    ]
    return f"{name}: {', '.join(told) if told else 'changed'}"


def _mean_change(*, before: float | None, after: float | None) -> str | None:
    if before == after:
        return None
    if before is None or after is None or before == 0:
        return f"mean from {_number(value=before)} to {_number(value=after)}"
    share = (after - before) / abs(before)
    return f"mean {'up' if share > 0 else 'down'} {abs(share):.1%}"


def _nulls_change(*, before: int, after: int) -> str | None:
    if before == after:
        return None
    return _more(before=before, after=after, noun="null")


def _more(*, before: int, after: int, noun: str) -> str:
    more = after - before
    plural = "" if abs(more) == 1 else "s"
    return f"{abs(more)} {'more' if more > 0 else 'fewer'} {noun}{plural}"


def _number(*, value: float | None) -> str:
    return "none" if value is None else f"{value:g}"
