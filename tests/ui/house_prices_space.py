import hashlib
import json
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import run_command
from fryer.cli.machine import Machine
from fryer.run.key_filter import EVERY_KEY
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui.areas import REGIONS
from fryer.ui.house_prices import BY_BAND, BY_REGION
from tests.cli.commits import NO_COMMITS
from tests.cli.fixture import CODE, LAND_REGISTRY, RANGE, WAIVERS, Served
from tests.examples.golden import DATASETS, EXAMPLES, LISTING, fixtures, input_fixtures
from tests.examples.zipped import zip_folder
from tests.fetch.local import CSV, Reply, Routes, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.test_discovery import RELEASES, SEARCH
from tests.run.test_runner import ROOMY
from tests.run.test_runner_features import LAYER, PUBLISHED

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.run.output import RunOutput

GEOJSON = "application/json; charset=utf-8"

SALES = "land_registry.price_paid"
POSTCODES = "ons.postcode_directory"
# The examples of both aggregates bring the same years of sales
SOLD = input_fixtures(asset=BY_REGION, read=SALES)
OUTLINED = fixtures(asset=REGIONS)
# The regions example's first region, served as the region the directory
# example places English postcodes in, so the map shades one region and
# leaves the rest grey
FIRST_REGION, PLACED_REGION = b'"E99000001"', b'"E12999001"'


def house_prices_run(*, folder: Path) -> RunOutput:
    # A night's run, as a scheduled one runs, of what the dashboard reads:
    # the aggregates' examples, built from the sales they bring and the
    # directory example, each fetched as its source serves it
    sleep = sleeper()
    machine = Machine(
        environ={"FRYER_ENV": "dev", "FRYER_PATH_WRITE": str(folder / "space")},
        user="someone",
        clock=sleep.clock,
        sleep=sleep,
        transport=lambda: mock_transport(routes=_routes(folder=folder)),
        datasets=_datasets(folder=folder / "datasets"),
        waivers=WAIVERS,
        code=lambda: CODE,
        goldens=UNDECLARED,
        commits=NO_COMMITS,
        console=CONSOLE,
        serve=Served(),
    )
    return run_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)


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
    outlines = (DATASETS / f"{REGIONS}.toml").read_text(encoding="utf-8")
    assert PUBLISHED in outlines
    listed = ", ".join(f'"{key}"' for key in OUTLINED)
    (folder / f"{REGIONS}.toml").write_text(
        outlines.replace(PUBLISHED, f"values = [{listed}]"), encoding="utf-8"
    )
    for asset in (POSTCODES, BY_REGION, BY_BAND):
        declared = DATASETS / f"{asset}.toml"
        (folder / declared.name).write_bytes(declared.read_bytes())
    return folder


def _routes(*, folder: Path) -> Routes:
    replies: dict[str, list[Reply]] = {
        SEARCH: [
            Reply(
                status=200,
                headers={"content-type": "application/json"},
                body=(EXAMPLES / POSTCODES / LISTING).read_bytes(),
            )
        ],
    }
    for key, data in _releases(folder=folder).items():
        replies[RELEASES[key]] = [_tagged(data=data, media_type="application/zip")]
    # Each year at its published url, which moves it to prod1, as the source does
    for key, path in SOLD.items():
        moved = f"http://prod1.{LAND_REGISTRY}/pp-{key}.csv"
        replies[f"http://prod.{LAND_REGISTRY}/pp-{key}.csv"] = [
            Reply(status=301, headers={"location": moved})
        ]
        replies[moved] = [_tagged(data=path.read_bytes(), media_type=CSV)]
    # Each resolution of the outlines counted, then a page a region, as the
    # declaration asks of the layer
    for key, path in OUTLINED.items():
        layer = LAYER.replace("{key}", key)
        pages = path.read_bytes().replace(FIRST_REGION, PLACED_REGION).splitlines()
        counted = {"type": "FeatureCollection", "properties": {"count": len(pages)}}
        replies[f"{layer}&returnCountOnly=true"] = [
            _layered(body=json.dumps({**counted, "features": []}).encode())
        ]
        for offset, page in enumerate(pages):
            paged = f"{layer}&resultOffset={offset}&resultRecordCount=1"
            replies[paged] = [_layered(body=page)]
    return Routes(replies=replies)


def _releases(*, folder: Path) -> Mapping[str, bytes]:
    # Each release of the directory example, zipped as the ONS serves it
    with tempfile.TemporaryDirectory(dir=folder) as work:
        return {
            key: zip_folder(folder=release, to=Path(work) / f"{key}.zip").read_bytes()
            for key, release in fixtures(asset=POSTCODES).items()
        }


def _layered(*, body: bytes) -> Reply:
    # Every page of a layer tagged by the layer's one version, as a layer that
    # did not change while it was paged is
    headers = {"content-type": GEOJSON, "etag": "sd1_1"}
    return Reply(status=200, headers=headers, body=body)


def _tagged(*, data: bytes, media_type: str) -> Reply:
    # Tagged by what it holds, as the sources tag theirs
    etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
    return Reply(
        status=200, headers={"content-type": media_type, "etag": etag}, body=data
    )
