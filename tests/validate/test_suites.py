import pytest

from fryer.core.declaration import (
    CollectedKeys,
    Column,
    DiscoveredKeys,
    DType,
    Keys,
    LinkListing,
    RangeKeys,
    StaticKeys,
    Table,
    Window,
)
from fryer.core.period import Step
from fryer.core.vocabulary import ColumnKind, Suite
from fryer.validate.dates import Interval, NoDateGaps
from fryer.validate.suites import suite_validators

TABLE = Table(
    primary_key=("sale_id",),
    columns={
        "sale_id": Column(dtype=DType.STR),
        "sold_on": Column(dtype=DType.DATE, kind=ColumnKind.EVENT_DATE),
        "listed_on": Column(dtype=DType.DATE),
        "recorded_at": Column(dtype=DType.DATETIME, kind=ColumnKind.EVENT_DATE),
    },
)
# The first key of each step, in its own format
STARTS = {
    Step.YEAR: "2020",
    Step.QUARTER: "2020-Q1",
    Step.MONTH: "2020-01",
    Step.DAY: "2020-01-01",
}


def _by(*, step: Step) -> RangeKeys:
    return RangeKeys(kind="range", step=step, start=STARTS[step])


@pytest.mark.parametrize(
    ("suite", "interval"),
    [
        (Suite.DAILY_SERIES, Interval.DAY),
        (Suite.MONTHLY_SERIES, Interval.MONTH),
        (Suite.YEARLY_SERIES, Interval.YEAR),
    ],
)
@pytest.mark.parametrize(
    "keys",
    [
        None,
        StaticKeys(kind="static", values=("all",)),
        DiscoveredKeys(
            kind="discovered",
            step=Step.MONTH,
            listing=LinkListing(
                kind="links",
                url="https://data.example.org/releases",
                media_type="text/html",
            ),
        ),
        CollectedKeys(kind="collected", window=Window.DAY),
    ],
    ids=["no keys", "one key", "discovered keys", "collected keys"],
)
def test_a_series_judges_gaps_in_each_event_date(
    suite: Suite, interval: Interval, keys: Keys | None
) -> None:
    # A key that is not a range of periods may hold the whole series. A date that is not
    # an event_date, such as when a sale was listed, is not a series
    assert suite_validators(suite=suite, table=TABLE, keys=keys) == (
        NoDateGaps(column="sold_on", interval=interval),
        NoDateGaps(column="recorded_at", interval=interval),
    )


@pytest.mark.parametrize(
    ("suite", "step", "interval"),
    [
        (Suite.YEARLY_SERIES, Step.YEAR, Interval.MONTH),
        (Suite.MONTHLY_SERIES, Step.YEAR, Interval.MONTH),
        (Suite.DAILY_SERIES, Step.YEAR, Interval.DAY),
        (Suite.YEARLY_SERIES, Step.QUARTER, Interval.MONTH),
        (Suite.DAILY_SERIES, Step.QUARTER, Interval.DAY),
        (Suite.YEARLY_SERIES, Step.MONTH, Interval.DAY),
        (Suite.MONTHLY_SERIES, Step.MONTH, Interval.DAY),
        (Suite.YEARLY_SERIES, Step.DAY, Interval.DAY),
        (Suite.DAILY_SERIES, Step.DAY, Interval.DAY),
    ],
)
def test_within_a_period_key_a_series_judges_gaps_a_step_finer(
    suite: Suite, step: Step, interval: Interval
) -> None:
    # Each key is judged alone, so a gap of a whole key could never be found
    # within it; the suite's own interval stays when it is finer still
    assert suite_validators(suite=suite, table=TABLE, keys=_by(step=step)) == (
        NoDateGaps(column="sold_on", interval=interval),
        NoDateGaps(column="recorded_at", interval=interval),
    )
