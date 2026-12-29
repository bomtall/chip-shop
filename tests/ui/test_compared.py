import pytest

from fryer.core.ids import ContentHash, RunId
from fryer.store.exported import NOTHING, Exported
from fryer.store.ledger_export import CheckRow, RunOutcome, RunRow, WaiverRow
from fryer.ui.charts import Unit
from fryer.ui.house_prices import BY_BAND, BY_REGION
from fryer.ui.published import Outcome, compared, unit_of
from fryer.ui.schools import PERCENTILES
from fryer.ui.snapshot import Snapshot
from fryer.validate.attached import table_validators
from fryer.validate.drift import Change
from fryer.validate.published import PublishedFigure, PublishedTotal
from tests.examples.golden import declaration
from tests.store.sample_export import GIT_SHA, sample_time, synthetic_hash

RUN = RunId("sample-run-3")
CONTENT = ContentHash(synthetic_hash(label="bands 2024"))
DECLARATIONS = {asset: declaration(asset=asset) for asset in (BY_REGION, BY_BAND)}
# The figures the declarations cite, in their order
FIGURES = [
    (asset, validator)
    for asset, declared in DECLARATIONS.items()
    if declared.table is not None
    for validator in table_validators(table=declared.table, keys=declared.keys)
    if isinstance(validator, PublishedFigure)
]
# England and Wales's median of 2024, the first figure of that key
ASSET, FIGURE = next((a, f) for a, f in FIGURES if f.key == "2024")
SNAPSHOT = Snapshot(
    run=RunRow(
        run=RUN,
        started_at=sample_time(day=3, minute=0),
        ended_at=sample_time(day=3, minute=9),
        git_sha=GIT_SHA,
        git_dirty=False,
        image_digest=None,
        outcome=RunOutcome.SUCCEEDED,
    ),
    keys={ASSET: {"2024": CONTENT}},
)


def _check(*, passed: bool, measured: str | None, expected: str) -> CheckRow:
    return CheckRow(
        run=RUN,
        asset=ASSET,
        key="2024",
        content_hash=CONTENT,
        validator=FIGURE.name,
        column_name=FIGURE.column,
        passed=passed,
        measured=measured,
        expected=expected,
    )


def _exported(
    *, checks: tuple[CheckRow, ...], waivers: tuple[WaiverRow, ...] = ()
) -> Exported:
    return Exported(
        runs=(SNAPSHOT.run,),
        steps=(),
        versions=(),
        inputs=(),
        fetches=(),
        snapshot_entries=(),
        checks=checks,
        waivers=waivers,
        probes=(),
    )


def _of(*, exported: Exported) -> dict[str, tuple[Outcome, float | None]]:
    return {
        each.figure.label: (each.outcome, each.measured)
        for each in compared(
            exported=exported, snapshot=SNAPSHOT, declarations=DECLARATIONS
        )
    }


def test_every_figure_the_declarations_cite_is_compared_in_their_order() -> None:
    found = compared(exported=NOTHING, snapshot=SNAPSHOT, declarations=DECLARATIONS)

    assert [(each.asset, each.figure) for each in found] == FIGURES


def test_each_figure_is_written_in_the_unit_of_what_it_is() -> None:
    found = compared(exported=NOTHING, snapshot=SNAPSHOT, declarations=DECLARATIONS)

    # The leasehold shares, then the medians of band_top, a column of money
    assert [each.unit for each in found] == [
        Unit.SHARE,
        Unit.SHARE,
        Unit.POUNDS,
        Unit.POUNDS,
        Unit.POUNDS,
    ]


def test_a_figure_of_a_column_of_no_unit_has_none() -> None:
    # A count of sales, written as the declaration writes it
    total = PublishedTotal(
        key="2024",
        label="Synthetic sales",
        column="sales",
        where=(),
        published=1.0,
        max_change=0.0,
        change=Change.AMOUNT,
        source=FIGURE.source,
        quote=FIGURE.quote,
    )
    table = DECLARATIONS[BY_REGION].table
    assert table is not None

    assert unit_of(figure=total, table=table) is None


def test_a_figure_of_a_column_of_shares_is_written_as_a_share() -> None:
    # The mean of each school's share of its pupils with grade 5 or above,
    # beside the mean of its Attainment 8, a score of no unit
    schools = declaration(asset=PERCENTILES)
    assert schools.table is not None
    figures = {
        validator.column: validator
        for validator in table_validators(table=schools.table, keys=schools.keys)
        if isinstance(validator, PublishedFigure)
    }

    assert unit_of(figure=figures["engmath_5"], table=schools.table) is Unit.SHARE
    assert unit_of(figure=figures["attainment8"], table=schools.table) is None


def test_a_key_the_snapshot_does_not_hold_is_said_to_be_unpublished() -> None:
    # It holds 2024 of the bands alone, judged by no check recorded
    outcomes = _of(exported=NOTHING)

    assert {figure.label: outcomes[figure.label][0] for _, figure in FIGURES} == {
        figure.label: Outcome.NOT_JUDGED
        if asset == ASSET and figure.key == "2024"
        else Outcome.NOT_PUBLISHED
        for asset, figure in FIGURES
    }


def test_the_check_of_the_published_content_gives_what_it_measured() -> None:
    exported = _exported(
        checks=(_check(passed=True, measured="291000.0", expected=FIGURE.expected()),)
    )

    assert _of(exported=exported)[FIGURE.label] == (Outcome.WITHIN, 291_000.0)


def test_a_check_by_a_rule_since_changed_is_not_taken_for_this_one() -> None:
    exported = _exported(
        checks=(_check(passed=True, measured="291000.0", expected="another rule"),)
    )

    assert _of(exported=exported)[FIGURE.label] == (Outcome.NOT_JUDGED, None)


# A waiver of the check below, in the run that recorded it
WAIVER = WaiverRow(
    run=RUN,
    asset=ASSET,
    key="2024",
    content_hash=CONTENT,
    validator=FIGURE.name,
    column_name=FIGURE.column,
    measured="250000.0",
    reason="Synthetic",
)


@pytest.mark.parametrize(
    ("waivers", "outcome"), [((WAIVER,), Outcome.WAIVED), ((), Outcome.OUTSIDE)]
)
def test_a_failed_check_is_said_to_be_waived_only_where_a_waiver_excused_it(
    waivers: tuple[WaiverRow, ...], outcome: Outcome
) -> None:
    failed = _check(passed=False, measured="250000.0", expected=FIGURE.expected())

    exported = _exported(checks=(failed,), waivers=waivers)

    assert _of(exported=exported)[FIGURE.label] == (outcome, 250_000.0)
