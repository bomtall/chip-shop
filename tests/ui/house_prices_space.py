from typing import TYPE_CHECKING

from fryer.store.lookup import ACCESS_CLASS
from fryer.ui.house_prices import BY_BAND, BY_REGION
from tests.cli.fixture import LAND_REGISTRY, RANGE
from tests.examples.golden import DATASETS, input_fixtures
from tests.fetch.local import CSV, Reply, Routes
from tests.ui.night import declare_placed, night_run, placed_replies, tagged

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

SALES = "land_registry.price_paid"
# The examples of both aggregates bring the same years of sales
SOLD = input_fixtures(asset=BY_REGION, read=SALES)


def house_prices_run(*, folder: Path) -> RunOutput:
    # A night's run of what the dashboard reads: the aggregates' examples,
    # built from the sales they bring and the directory example
    return night_run(
        folder=folder,
        datasets=_datasets(folder=folder / "datasets"),
        routes=_routes(folder=folder),
    )


def house_prices_space(*, folder: Path) -> Path:
    # The tree fryer ui would name, once the run has published
    house_prices_run(folder=folder)
    return folder / "space" / ACCESS_CLASS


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
    declare_placed(folder=folder)
    for asset in (BY_REGION, BY_BAND):
        declared = DATASETS / f"{asset}.toml"
        (folder / declared.name).write_bytes(declared.read_bytes())
    return folder


def _routes(*, folder: Path) -> Routes:
    replies = placed_replies(folder=folder)
    # Each year at its published url, which moves it to prod1, as the source does
    for key, path in SOLD.items():
        moved = f"http://prod1.{LAND_REGISTRY}/pp-{key}.csv"
        replies[f"http://prod.{LAND_REGISTRY}/pp-{key}.csv"] = [
            Reply(status=301, headers={"location": moved})
        ]
        replies[moved] = [tagged(data=path.read_bytes(), media_type=CSV)]
    return Routes(replies=replies)
