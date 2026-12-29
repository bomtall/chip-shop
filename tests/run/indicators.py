from typing import TYPE_CHECKING

from fryer.core.graph import load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.runner import run
from tests.examples.golden import DATASETS
from tests.fetch.local import Routes, Sleeper, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.run.output import RunOutput


def source_graph(*, tmp_path: Path, assets: Iterable[str]) -> Graph:
    # One source's declarations alone, so a run asks no other source
    folder = tmp_path / "datasets"
    folder.mkdir()
    for asset in assets:
        name = f"{asset}.toml"
        (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def indicator_run(
    *, tmp_path: Path, graph: Graph, routes: Routes, sleep: Sleeper
) -> RunOutput:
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
            goldens=UNDECLARED,
            asked=EVERY_KEY,
            free_space=PLENTY,
        )
