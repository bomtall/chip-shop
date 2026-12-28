import hashlib
import json
import tempfile
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import run_command
from fryer.cli.machine import Machine
from fryer.fetch.gho_odata import NEWEST, WHOLE
from fryer.fetch.located import key_url
from fryer.fetch.world_bank_paged import PER_PAGE, PROBED
from fryer.run.key_filter import EVERY_KEY
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui.money import EUROPE, PROPERTY, RATES
from fryer.ui.world import DEVELOPMENT, EMISSIONS, HEALTH
from tests.cli.commits import NO_COMMITS
from tests.cli.fixture import CODE, WAIVERS, Served
from tests.examples.golden import DATASETS, declaration, declared_source, input_fixtures
from tests.examples.zipped import zip_folder
from tests.fetch.local import Reply, Routes, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.test_runner import ROOMY

if TYPE_CHECKING:
    from collections.abc import Iterable

    from fryer.core.declaration import AssetName

# What each dashboard reads, built in a night's run of the examples: each
# aggregate from the inputs its example brings, served as each source serves
# them, so the run builds what the goldens hold
WORLD_PANELS = (DEVELOPMENT, HEALTH, EMISSIONS)
MONEY_PANELS = (RATES, PROPERTY, EUROPE)
JSON = "application/json;charset=utf-8"
WHO_JSON = (
    "application/json; odata.metadata=minimal; odata.streaming=true; charset=utf-8"
)


def world_space(*, folder: Path) -> Path:
    return _space(folder=folder, panels=WORLD_PANELS)


def money_space(*, folder: Path) -> Path:
    return _space(folder=folder, panels=MONEY_PANELS)


def _space(*, folder: Path, panels: Iterable[AssetName]) -> Path:
    # The tree fryer ui would name, once the run has published
    inputs = {
        read: asset for asset in panels for read in declaration(asset=asset).reads
    }
    sleep = sleeper()
    datasets = folder / "datasets"
    datasets.mkdir()
    for asset in (*panels, *inputs):
        name = f"{asset}.toml"
        (datasets / name).write_bytes((DATASETS / name).read_bytes())
    replies: dict[str, list[Reply]] = {}
    for read, asset in inputs.items():
        replies |= _served(read=read, asset=asset, folder=folder)
    machine = Machine(
        environ={"FRYER_ENV": "dev", "FRYER_PATH_WRITE": str(folder / "space")},
        user="someone",
        clock=sleep.clock,
        sleep=sleep,
        transport=lambda: mock_transport(routes=Routes(replies=replies)),
        datasets=datasets,
        waivers=WAIVERS,
        code=lambda: CODE,
        goldens=UNDECLARED,
        commits=NO_COMMITS,
        console=CONSOLE,
        serve=Served(),
    )
    run_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)
    return folder / "space" / ACCESS_CLASS


def _served(
    *, read: AssetName, asset: AssetName, folder: Path
) -> dict[str, list[Reply]]:
    # Each key of an input, at its url, as its source serves it
    source = declared_source(asset=read)
    replies: dict[str, list[Reply]] = {}
    for key, path in input_fixtures(asset=asset, read=read).items():
        url = key_url(url=str(source.url), key=key)
        if read.startswith("world_bank."):
            replies |= _paged(url=url, path=path)
        elif read.startswith("who."):
            replies |= _answered(url=url, key=key, path=path)
        elif path.is_dir():
            with tempfile.TemporaryDirectory(dir=folder) as work:
                zipped = zip_folder(folder=path, to=Path(work) / f"{key}.zip")
                replies[url] = [
                    _tagged(data=zipped.read_bytes(), media_type="application/zip")
                ]
        else:
            media = str(source.params["media_type"])
            replies[url] = [_tagged(data=path.read_bytes(), media_type=media)]
    return replies


def _paged(*, url: str, path: Path) -> dict[str, list[Reply]]:
    # One page of every record, and the page of one a probe asks for
    metadata, records = json.loads(path.read_bytes())
    probed = {**metadata, "pages": metadata["total"], "per_page": PROBED}
    return {
        f"{url}?format=json&per_page={PER_PAGE}&page=1": [
            _json(page=[metadata, records], media_type=JSON)
        ],
        f"{url}?format=json&per_page={PROBED}&page=1": [
            _json(page=[probed, records[:PROBED]], media_type=JSON)
        ],
    }


def _answered(*, url: str, key: str, path: Path) -> dict[str, list[Reply]]:
    # Every record in one answer, and the newest date a probe asks for
    body = path.read_bytes().removesuffix(b"\n")
    answer = json.loads(body)
    newest = max(
        (record["Date"] for record in answer["value"]), key=datetime.fromisoformat
    )
    return {
        f"{url}?{WHOLE}": [
            Reply(status=200, headers={"content-type": WHO_JSON}, body=body)
        ],
        f"{url}?{NEWEST}": [
            _json(
                page={
                    "@odata.context": f"{url.removesuffix(key)}$metadata#{key}(Date)",
                    "value": [{"Date": newest}],
                },
                media_type=WHO_JSON,
            )
        ],
    }


def _json(*, page: object, media_type: str) -> Reply:
    body = json.dumps(page, separators=(",", ":")).encode()
    return Reply(status=200, headers={"content-type": media_type}, body=body)


def _tagged(*, data: bytes, media_type: str) -> Reply:
    # Tagged by what it holds, as the sources tag theirs
    etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
    return Reply(
        status=200, headers={"content-type": media_type, "etag": etag}, body=data
    )
