from typing import TYPE_CHECKING

from fryer.run.code import derived_build
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.published import PublishedFigure
from fryer.validate.registry import VALIDATORS
from fryer.validate.validator import Baseline, Subject, ValidatorName
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    declaration,
    declared_table,
    derived_inputs,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import AssetName, Key
    from fryer.validate.validator import Check

# The reconciliations, which judge a derived key against what it was built from
CONSERVED = frozenset({ValidatorName.ROWS_CONSERVED, ValidatorName.TOTAL_CONSERVED})
# The published figures, which judge a key against what was published of it
FIGURES = frozenset(
    name for name, kind in VALIDATORS.items() if issubclass(kind, PublishedFigure)
)


def derived_subject(*, asset: str, key: Key, location: Path) -> Subject:
    # One key of a derived example, built from its inputs' fixtures, as a run
    # gives it to be judged
    return subject_of(
        asset=asset,
        key=key,
        inputs=derived_inputs(asset=asset, key=key, location=location),
    )


def subject_of(
    *, asset: str, key: Key, inputs: Mapping[AssetName, pl.LazyFrame]
) -> Subject:
    # One key of a derived asset, built from inputs, as a run gives it to be
    # judged
    table = declared_table(asset=asset)
    data = derived_build(declaration=declaration(asset=asset)).frame(inputs=inputs)
    return Subject(
        asset=asset,
        key=key,
        data=data,
        inputs=inputs,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=AFTER_EVERY_KEY,
    )


def derived_checks(*, subject: Subject) -> list[Check]:
    # Every check of the subject's asset, judged against what it was built
    # from, as a run judges it
    return [
        validator.check(subject=subject)
        for validator in table_validators(
            table=declared_table(asset=subject.asset), keys=None
        )
    ]


def measured_nothing(
    *, checks: list[Check], of: frozenset[ValidatorName]
) -> list[Check]:
    # The checks of those validators that passed by judging nothing: a
    # reconciliation of no rows, or a figure of another key
    return [
        check for check in checks if check.validator in of and check.measured is None
    ]


def cited_figures(*, asset: str) -> list[PublishedFigure]:
    # The published figures an asset's declaration cites
    return [
        validator
        for validator in table_validators(table=declared_table(asset=asset), keys=None)
        if isinstance(validator, PublishedFigure)
    ]


def figure_keys(*, asset: str) -> frozenset[Key]:
    # The keys the figures an asset's declaration cites are of
    return frozenset(figure.key for figure in cited_figures(asset=asset))
