import hashlib
import json
import shutil
import tempfile
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import run_command
from fryer.cli.machine import Machine
from fryer.core.clock import FrozenClock
from fryer.run.key_filter import EVERY_KEY
from fryer.store.exported import exported
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui import dashboard
from fryer.ui.areas import REGIONS
from fryer.ui.snapshot import newest_snapshot, published
from tests.cli.commits import NO_COMMITS
from tests.cli.fixture import CODE, WAIVERS, Served
from tests.examples.golden import DATASETS, EXAMPLES, LISTING, fixtures
from tests.examples.zipped import zip_folder
from tests.fetch.local import START, Reply, Routes, Sleeper, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_discovery import POSTCODES, RELEASES, SEARCH
from tests.run.test_runner import ROOMY
from tests.run.test_runner_features import LAYER, PUBLISHED

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from datetime import datetime

    import pytest

    from fryer.core.declaration import AssetName
    from fryer.store.exported import Exported
    from fryer.ui.snapshot import Published, Snapshot

# What every subject dashboard's tests read: a night's run of the examples of
# its aggregates, each source served as it serves them. Most place what they
# count in regions, so they read the directory example too, and the regions
# example's outlines, which the map draws
GEOJSON = "application/json; charset=utf-8"
OUTLINED = fixtures(asset=REGIONS)
# The regions example's first region, served as the region the directory
# example places English postcodes in, so the map shades one region and
# leaves the rest grey
FIRST_REGION, PLACED_REGION = b'"E99000001"', b'"E12999001"'
# The night after the first run, when a source may have changed its rows
LATER = START + timedelta(days=1)


def dashboard_space(
    *, folder: Path, datasets: Path, replies: Mapping[str, list[Reply]], at: datetime
) -> Path:
    # A night's run, as a scheduled one runs, at at, of the assets declared in
    # datasets, each source answered by replies, and the tree fryer ui would
    # name once the run has published
    sleep = Sleeper(clock=FrozenClock(at=at))
    machine = Machine(
        environ={
            "FRYER_ENV": "dev",
            "FRYER_PATH_WRITE": str(folder / "space"),
            "FRYER_MIN_FREE_BYTES": str(HEADROOM),
        },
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
        free_space=PLENTY,
    )
    run_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)
    return folder / "space" / ACCESS_CLASS


def fewer_rows(*, path: Path) -> bytes:
    # The file without its last row, as a source that withdrew one serves it
    return b"".join(path.read_bytes().splitlines(keepends=True)[:-1])


def without_objects(*, space: Path, kept: Iterable[AssetName], to: Path) -> Path:
    # A copy of the space without the objects of any asset but those kept, so
    # a page that read another would fail
    snapshot = newest_snapshot(exported=exported(root=space))
    assert snapshot is not None
    shown = {content for asset in kept for content in snapshot.keys[asset].values()}
    unshown = {
        content for keys in snapshot.keys.values() for content in keys.values()
    } - shown
    return shutil.copytree(
        space, to, symlinks=True, ignore=shutil.ignore_patterns(*unshown)
    )


def assets_read(*, monkeypatch: pytest.MonkeyPatch) -> list[AssetName]:
    # Each asset the loader every dashboard shares reads from here on, in
    # the order it reads them, as a test of what a page reads
    read: list[AssetName] = []

    def recorded(
        *, root: Path, exported: Exported, snapshot: Snapshot, asset: AssetName
    ) -> Published | None:
        read.append(asset)
        return published(root=root, exported=exported, snapshot=snapshot, asset=asset)

    monkeypatch.setattr(dashboard, "published", recorded)
    return read


def copied(*, folder: Path, assets: Iterable[AssetName]) -> None:
    # Declarations as the repo has them
    for asset in assets:
        declared = DATASETS / f"{asset}.toml"
        (folder / declared.name).write_bytes(declared.read_bytes())


def placed_datasets(*, folder: Path, assets: Iterable[AssetName]) -> None:
    # The outlines of the regions example's keys alone, as static keys, which
    # changes nothing a key holds, and the directory and the assets given as
    # declared: what a dashboard reads that places rows in regions and maps
    # them
    outlines = (DATASETS / f"{REGIONS}.toml").read_text(encoding="utf-8")
    assert PUBLISHED in outlines
    listed = ", ".join(f'"{key}"' for key in OUTLINED)
    (folder / f"{REGIONS}.toml").write_text(
        outlines.replace(PUBLISHED, f"values = [{listed}]"), encoding="utf-8"
    )
    copied(folder=folder, assets=(POSTCODES, *assets))


def placed_replies(*, folder: Path) -> dict[str, list[Reply]]:
    # The directory example's listing and releases, and the regions
    # example's outlines, each as its source serves it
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
        replies[RELEASES[key]] = [tagged(data=data, media_type="application/zip")]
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
    return replies


def tagged(*, data: bytes, media_type: str) -> Reply:
    # Tagged by what it holds, as the sources tag theirs
    etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
    return Reply(
        status=200, headers={"content-type": media_type, "etag": etag}, body=data
    )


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
