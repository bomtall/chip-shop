from typing import TYPE_CHECKING

from fryer.ui.house_prices import BY_BAND, BY_REGION
from tests.cli.fixture import RANGE, SALES, fixture_replies
from tests.examples.golden import DATASETS, input_fixtures
from tests.fetch.local import CSV, START, Reply
from tests.ui.dashboard_space import (
    LATER,
    dashboard_space,
    fewer_rows,
    placed_datasets,
    placed_replies,
    tagged,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime
    from pathlib import Path

    from fryer.core.declaration import AssetName, Key

# The examples of both aggregates bring the same years of sales
SOLD = input_fixtures(asset=BY_REGION, read=SALES)


def house_prices_space(*, folder: Path) -> Path:
    # The aggregates' examples, built from the sales they bring and the
    # directory example, in the tree fryer ui would name
    sales_datasets(folder=folder / "datasets", assets=(BY_REGION, BY_BAND))
    return _ran(
        folder=folder,
        sold={key: path.read_bytes() for key, path in SOLD.items()},
        at=START,
    )


def house_prices_later(*, folder: Path) -> Path:
    # The night after house_prices_space ran in folder, each year's sales
    # one fewer, so what that run published is no longer what readers see
    return _ran(
        folder=folder,
        sold={key: fewer_rows(path=path) for key, path in SOLD.items()},
        at=LATER,
    )


def _ran(*, folder: Path, sold: Mapping[Key, bytes], at: datetime) -> Path:
    return dashboard_space(
        folder=folder,
        datasets=folder / "datasets",
        replies={**placed_replies(folder=folder), **sold_replies(sold=sold)},
        at=at,
    )


def sales_datasets(*, folder: Path, assets: Sequence[AssetName]) -> Path:
    # The sales of the examples' years alone, as static keys, which changes
    # nothing a key holds, and the directory, the outlines and the assets
    # given as declared
    folder.mkdir()
    sales = (DATASETS / f"{SALES}.toml").read_text(encoding="utf-8")
    assert RANGE in sales
    listed = ", ".join(f'"{key}"' for key in SOLD)
    (folder / f"{SALES}.toml").write_text(
        sales.replace(RANGE, f'kind = "static"\nvalues = [{listed}]\n'),
        encoding="utf-8",
    )
    placed_datasets(folder=folder, assets=assets)
    return folder


def sold_replies(*, sold: Mapping[Key, bytes]) -> dict[str, list[Reply]]:
    # Each year's sales as the source serves them
    return fixture_replies(
        files={key: tagged(data=data, media_type=CSV) for key, data in sold.items()}
    )
