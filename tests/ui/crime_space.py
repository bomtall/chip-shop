from typing import TYPE_CHECKING

from fryer.core.period import Step, first_day, period_on
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui.crime import AGGREGATES, BY_REGION, STREET_CRIME
from tests.examples.golden import DATASETS, input_fixtures
from tests.examples.zipped import served
from tests.fetch.local import START, Reply, Routes
from tests.ui.night import declare_placed, night_run, placed_replies, tagged

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

# The examples of the three aggregates bring the same months of crime
RECORDED = input_fixtures(asset=BY_REGION, read=STREET_CRIME)
YEARS = sorted({key[:4] for key in RECORDED})
# The declaration lists every month since the first archive to two months
# before the run; a run on the examples lists only theirs, by a lag that ends
# the range at their last
LAG = "lag_steps = 2\n"


def crime_run(*, folder: Path) -> RunOutput:
    # A night's run of what the dashboard reads: the aggregates' examples,
    # built from the crimes they bring and the directory example
    return night_run(
        folder=folder,
        datasets=_datasets(folder=folder / "datasets"),
        routes=_routes(folder=folder),
    )


def crime_space(*, folder: Path) -> Path:
    # The tree fryer ui would name, once the run has published
    crime_run(folder=folder)
    return folder / "space" / ACCESS_CLASS


def _datasets(*, folder: Path) -> Path:
    folder.mkdir()
    declared = (DATASETS / f"{STREET_CRIME}.toml").read_text(encoding="utf-8")
    # The fixture starts at the declaration's first month, so only the lag
    # is changed
    assert LAG in declared
    assert f'start = "{min(RECORDED)}"\n' in declared
    last = period_on(step=Step.MONTH, day=first_day(step=Step.MONTH, key=max(RECORDED)))
    lag = period_on(step=Step.MONTH, day=START.date()) - last
    (folder / f"{STREET_CRIME}.toml").write_text(
        declared.replace(LAG, f"lag_steps = {lag}\n"), encoding="utf-8"
    )
    declare_placed(folder=folder)
    for asset in AGGREGATES:
        aggregate = DATASETS / f"{asset}.toml"
        (folder / aggregate.name).write_bytes(aggregate.read_bytes())
    return folder


def _routes(*, folder: Path) -> Routes:
    replies = placed_replies(folder=folder)
    zipped = folder / "zipped"
    zipped.mkdir()
    # Each month's archive at its page's url, which moves it to the bucket
    for key, raw in RECORDED.items():
        page = f"https://data.police.uk/data/archive/{key}.zip"
        bucket = f"https://policeuk-data.s3.amazonaws.com/archive/{key}.zip"
        replies[page] = [Reply(status=302, headers={"location": bucket})]
        archive = served(raw=raw, into=zipped).read_bytes()
        replies[bucket] = [tagged(data=archive, media_type="application/zip")]
    return Routes(replies=replies)
