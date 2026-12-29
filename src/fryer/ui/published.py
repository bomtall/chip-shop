from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from fryer.core.vocabulary import ColumnKind
from fryer.run.status import excused
from fryer.ui.charts import Unit
from fryer.validate.attached import table_validators
from fryer.validate.published import PublishedFigure, PublishedShare

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName, Declaration, Table
    from fryer.store.exported import Exported
    from fryer.store.ledger_export import CheckRow
    from fryer.ui.snapshot import Snapshot


class Outcome(StrEnum):
    # What a published figure's check of the content readers see found
    WITHIN = "within"
    WAIVED = "outside, waived"
    OUTSIDE = "outside"
    # The snapshot holds no such key, as the examples hold none of the years
    # the real figures are of
    NOT_PUBLISHED = "key not published"
    # The key is published but was judged before its check was declared, or
    # by a rule since changed, so no check of it as declared is recorded
    NOT_JUDGED = "not judged as declared"


@dataclass(frozen=True, kw_only=True)
class Compared:
    # A figure a declaration cites, and what the ledger says its check of the
    # published key measured; None where no check of it was recorded
    asset: AssetName
    figure: PublishedFigure
    outcome: Outcome
    measured: float | None
    # How the figure is written, as a chart writes its unit; None for a
    # number of no unit, written as the declaration writes it
    unit: Unit | None


def compared(
    *,
    exported: Exported,
    snapshot: Snapshot,
    declarations: Mapping[AssetName, Declaration],
) -> tuple[Compared, ...]:
    # The figures are said once, in the declarations, and measured once, as
    # the run judged the key, so the page shows both as they were recorded
    return tuple(
        _compared(
            exported=exported,
            snapshot=snapshot,
            asset=asset,
            figure=figure,
            unit=unit_of(figure=figure, table=declaration.table),
        )
        for asset, declaration in declarations.items()
        if declaration.table is not None
        for figure in table_validators(table=declaration.table, keys=declaration.keys)
        if isinstance(figure, PublishedFigure)
    )


def unit_of(*, figure: PublishedFigure, table: Table) -> Unit | None:
    # A share is a share whatever it counts; any other figure has the unit
    # of the column it is of, as money has, and a share has, as a mean of
    # each school's share of its pupils
    if isinstance(figure, PublishedShare):
        return Unit.SHARE
    column = table.columns.get(figure.column)
    kind = None if column is None else column.kind
    if kind == ColumnKind.SHARE:
        return Unit.SHARE
    if kind == ColumnKind.MONEY_GBP:
        return Unit.POUNDS
    return None


def _compared(
    *,
    exported: Exported,
    snapshot: Snapshot,
    asset: AssetName,
    figure: PublishedFigure,
    unit: Unit | None,
) -> Compared:
    content = snapshot.keys.get(asset, {}).get(figure.key)
    if content is None:
        return Compared(
            asset=asset,
            figure=figure,
            outcome=Outcome.NOT_PUBLISHED,
            measured=None,
            unit=unit,
        )
    found = [
        check
        for check in exported.checks
        if (check.asset, check.key, check.content_hash) == (asset, figure.key, content)
        and (check.validator, check.column_name, check.expected)
        == (figure.name, figure.column, figure.expected())
    ]
    if not found:
        return Compared(
            asset=asset,
            figure=figure,
            outcome=Outcome.NOT_JUDGED,
            measured=None,
            unit=unit,
        )
    # The newest, as the same content may have been judged again
    check = found[-1]
    return Compared(
        asset=asset,
        figure=figure,
        outcome=_outcome(exported=exported, check=check),
        measured=None if check.measured is None else float(check.measured),
        unit=unit,
    )


def _outcome(*, exported: Exported, check: CheckRow) -> Outcome:
    if check.passed:
        return Outcome.WITHIN
    return (
        Outcome.WAIVED if excused(exported=exported, check=check) else Outcome.OUTSIDE
    )
