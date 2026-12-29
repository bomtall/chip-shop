from typing import TYPE_CHECKING

from fryer.ui.collisions import BY_CIRCUMSTANCE, BY_REGION
from tests.examples.golden import input_fixtures
from tests.fetch.local import CSV, START, Reply
from tests.run.test_discovery import COLLISIONS, DATA, JSON, LISTED, PAGE
from tests.ui.dashboard_space import (
    dashboard_space,
    placed_datasets,
    placed_replies,
    tagged,
)

if TYPE_CHECKING:
    from pathlib import Path

# The regions example's collisions, which the directory example places, so
# both aggregates count the same ones
HAPPENED = input_fixtures(asset=BY_REGION, read=COLLISIONS)


def collisions_space(*, folder: Path) -> Path:
    # The aggregates' examples, built from the collisions the regions example
    # brings and the directory example, in the tree fryer ui would name
    datasets = folder / "datasets"
    datasets.mkdir()
    placed_datasets(folder=datasets, assets=(COLLISIONS, BY_CIRCUMSTANCE, BY_REGION))
    return dashboard_space(
        folder=folder,
        datasets=datasets,
        replies={**placed_replies(folder=folder), **_happened()},
        at=START,
    )


def _happened() -> dict[str, list[Reply]]:
    # The page listing each year, then each year's file where it links to it
    replies: dict[str, list[Reply]] = {
        PAGE: [Reply(status=200, headers={"content-type": JSON}, body=LISTED)]
    }
    for key, path in HAPPENED.items():
        replies[DATA.replace("{key}", key)] = [
            tagged(data=path.read_bytes(), media_type=CSV)
        ]
    return replies
