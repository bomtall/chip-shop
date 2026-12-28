from typing import TYPE_CHECKING

from fryer.ui.house_prices import BY_BAND, BY_REGION
from tests.cli.fixture import LAND_REGISTRY, RANGE
from tests.examples.golden import DATASETS, input_fixtures
from tests.fetch.local import CSV, START, Reply
from tests.ui.dashboard_space import (
    dashboard_space,
    placed_datasets,
    placed_replies,
    tagged,
)

if TYPE_CHECKING:
    from pathlib import Path

SALES = "land_registry.price_paid"
# The examples of both aggregates bring the same years of sales
SOLD = input_fixtures(asset=BY_REGION, read=SALES)


def house_prices_space(*, folder: Path) -> Path:
    # The aggregates' examples, built from the sales they bring and the
    # directory example, in the tree fryer ui would name
    return dashboard_space(
        folder=folder,
        datasets=_datasets(folder=folder / "datasets"),
        replies={**placed_replies(folder=folder), **_sold()},
        at=START,
    )


def _datasets(*, folder: Path) -> Path:
    # The sales of the examples' years alone, as static keys, which changes
    # nothing a key holds, and the rest as declared
    folder.mkdir()
    sales = (DATASETS / f"{SALES}.toml").read_text(encoding="utf-8")
    assert RANGE in sales
    listed = ", ".join(f'"{key}"' for key in SOLD)
    (folder / f"{SALES}.toml").write_text(
        sales.replace(RANGE, f'kind = "static"\nvalues = [{listed}]\n'),
        encoding="utf-8",
    )
    placed_datasets(folder=folder, assets=(BY_REGION, BY_BAND))
    return folder


def _sold() -> dict[str, list[Reply]]:
    # Each year at its published url, which moves it to prod1, as the source does
    replies: dict[str, list[Reply]] = {}
    for key, path in SOLD.items():
        moved = f"http://prod1.{LAND_REGISTRY}/pp-{key}.csv"
        replies[f"http://prod.{LAND_REGISTRY}/pp-{key}.csv"] = [
            Reply(status=301, headers={"location": moved})
        ]
        replies[moved] = [tagged(data=path.read_bytes(), media_type=CSV)]
    return replies
