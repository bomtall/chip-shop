import json
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.clean.wkb import wkb_of
from fryer.core.graph import load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.run.output import RunOutput

REGIONS = "ons.regions_december_2023"
FIXTURES = fixtures(asset=REGIONS)
LAYER = (
    "https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services/"
    "Regions_December_2023_Boundaries_EN_{key}/FeatureServer/0/query"
    "?where=1%3D1&outFields=%2A&outSR=4326&orderByFields=FID&f=geojson"
)
# Every resolution the source publishes; a run on the fixture expects only those
# the fixture holds
PUBLISHED = 'values = ["BFE", "BFC", "BGC", "BSC", "BUC"]'


def _graph(*, tmp_path: Path) -> Graph:
    text = (DATASETS / f"{REGIONS}.toml").read_text(encoding="utf-8")
    assert PUBLISHED in text
    listed = ", ".join(f'"{key}"' for key in FIXTURES)
    folder = tmp_path / "datasets"
    folder.mkdir()
    (folder / f"{REGIONS}.toml").write_text(
        text.replace(PUBLISHED, f"values = [{listed}]"), encoding="utf-8"
    )
    return load_graph(directory=folder)


def _served(*, body: bytes) -> Reply:
    headers = {"content-type": "application/json; charset=utf-8", "etag": "sd1_1"}
    return Reply(status=200, headers=headers, body=body)


def _routes() -> Routes:
    # Each key's fixture served as the layer serves it: counted, then a page a
    # region, as the declaration asks
    replies: dict[str, list[Reply]] = {}
    for key, path in FIXTURES.items():
        layer = LAYER.replace("{key}", key)
        pages = path.read_bytes().splitlines()
        counted = {"type": "FeatureCollection", "properties": {"count": len(pages)}}
        replies[f"{layer}&returnCountOnly=true"] = [
            _served(body=json.dumps({**counted, "features": []}).encode())
        ]
        for offset, page in enumerate(pages):
            paged = f"{layer}&resultOffset={offset}&resultRecordCount=1"
            replies[paged] = [_served(body=page)]
    return Routes(replies=replies)


def _run(*, tmp_path: Path, graph: Graph, routes: Routes, sleep: Sleeper) -> RunOutput:
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=Settings(
                env=Env.DEV,
                path_write=tmp_path / "space",
                path_read=(),
                min_free_bytes=HEADROOM,
            ),
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
        )


def test_a_run_pages_a_boundary_set_and_publishes_its_shapes(tmp_path: Path) -> None:
    location = tmp_path / "space"

    output = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path),
        routes=_routes(),
        sleep=sleeper(),
    )

    assert output.run.outcome == RunOutcome.SUCCEEDED
    built = {
        result.key: result.content_hash
        for result in output.results
        if isinstance(result, Built) and result.asset == REGIONS
    }
    assert built == read_golden(asset=REGIONS).content
    store = DiskStore(location=location)
    published = store.resolve(asset=REGIONS)["BUC"]
    regions = store.scan_object(content=published).collect()
    # The fixture's first region, as the source drew it, read back from the store
    first = json.loads(FIXTURES["BUC"].read_bytes().splitlines()[0])
    feature = first["features"][0]
    stored = regions.filter(code=feature["properties"]["RGN23CD"]).row(0, named=True)
    assert stored["geometry"] == wkb_of(geometry=feature["geometry"])


def test_a_layer_of_the_same_version_is_asked_only_its_count(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path)
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes()

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.results == ()
    assert routes.downloads() == [
        f"{LAYER.replace('{key}', key)}&returnCountOnly=true" for key in FIXTURES
    ]
