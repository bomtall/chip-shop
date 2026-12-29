from typing import TYPE_CHECKING

from fryer.ui.collisions import BY_CIRCUMSTANCE, BY_REGION
from tests.examples.golden import input_fixtures
from tests.fetch.local import CSV, START, Reply
from tests.run.test_discovery import COLLISIONS, DATA, JSON, LISTED, PAGE
from tests.ui.dashboard_space import (
    LATER,
    dashboard_space,
    fewer_rows,
    placed_datasets,
    placed_replies,
    tagged,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime
    from pathlib import Path

    from fryer.core.declaration import Key

# The regions example's collisions, which the directory example places, so
# both aggregates count the same ones
HAPPENED = input_fixtures(asset=BY_REGION, read=COLLISIONS)


def collisions_space(*, folder: Path) -> Path:
    # The aggregates' examples, built from the collisions the regions example
    # brings and the directory example, in the tree fryer ui would name
    datasets = folder / "datasets"
    datasets.mkdir()
    placed_datasets(folder=datasets, assets=(COLLISIONS, BY_CIRCUMSTANCE, BY_REGION))
    return _ran(
        folder=folder,
        happened={key: path.read_bytes() for key, path in HAPPENED.items()},
        at=START,
    )


def collisions_later(*, folder: Path) -> Path:
    # The night after collisions_space ran in folder, each year's collisions
    # one fewer, so what that run published is no longer what readers see
    return _ran(
        folder=folder,
        happened={key: fewer_rows(path=path) for key, path in HAPPENED.items()},
        at=LATER,
    )


def _ran(*, folder: Path, happened: Mapping[Key, bytes], at: datetime) -> Path:
    return dashboard_space(
        folder=folder,
        datasets=folder / "datasets",
        replies={**placed_replies(folder=folder), **_happened(happened=happened)},
        at=at,
    )


def _happened(*, happened: Mapping[Key, bytes]) -> dict[str, list[Reply]]:
    # The page listing each year, then each year's file where it links to it
    replies: dict[str, list[Reply]] = {
        PAGE: [Reply(status=200, headers={"content-type": JSON}, body=LISTED)]
    }
    for key, data in happened.items():
        replies[DATA.replace("{key}", key)] = [tagged(data=data, media_type=CSV)]
    return replies
