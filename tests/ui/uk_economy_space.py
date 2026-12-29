from typing import TYPE_CHECKING

from fryer.core.load import load_declaration
from fryer.ui.uk_economy import BY_MONTH, BY_YEAR
from tests.examples.golden import AFTER_EVERY_KEY, DATASETS, input_fixtures
from tests.run.test_runner_ons_time_series import SERVED
from tests.ui.dashboard_space import copied, dashboard_space, tagged

if TYPE_CHECKING:
    from pathlib import Path

    from tests.fetch.local import Reply

# Each ONS dataset an aggregate reads, by the aggregate, and the inputs its
# example brings
READ = {
    read: asset
    for asset in (BY_MONTH, BY_YEAR)
    for read in load_declaration(path=DATASETS / f"{asset}.toml").reads
}
INPUTS = {read: input_fixtures(asset=asset, read=read) for read, asset in READ.items()}


def uk_economy_space(*, folder: Path) -> Path:
    # The aggregates' examples, built from the series they bring, each
    # fetched as the ONS serves it, after the examples' releases, in the tree
    # fryer ui would name
    datasets = folder / "datasets"
    datasets.mkdir()
    copied(folder=datasets, assets=(BY_MONTH, BY_YEAR, *READ))
    return dashboard_space(
        folder=folder, datasets=datasets, replies=_released(), at=AFTER_EVERY_KEY
    )


def _released() -> dict[str, list[Reply]]:
    # Each dataset's one file at its url, the key in it, as the ONS serves it
    replies: dict[str, list[Reply]] = {}
    for read, keys in INPUTS.items():
        source = load_declaration(path=DATASETS / f"{read}.toml").source
        assert source is not None
        assert source.url is not None
        for key, path in keys.items():
            replies[source.url.replace("{key}", key)] = [
                tagged(data=path.read_bytes(), media_type=SERVED["content-type"])
            ]
    return replies
