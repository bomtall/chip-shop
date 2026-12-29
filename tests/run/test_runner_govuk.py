from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.fetch.govuk_pages import attachment, content_item
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

USE = "desnz.electricity_consumption_by_region"
RAW = f"raw.{USE}"
KEY = "all"
PAGE = (
    "https://www.gov.uk/api/content/government/statistical-data-sets/"
    "stacked-electricity-consumption-statistics-data"
)
MEDIA = "https://assets.publishing.service.gov.uk/media"
# Each upload at a folder of its own id, so a release is at a new url
FILENAME = "elec_region_stacked_2005-2025.csv"
FILE = f"{MEDIA}/0a1b2c3d4e5f60718293a4b5/{FILENAME}"
RELEASED_FILENAME = "elec_region_stacked_2005-2026.csv"
RELEASED = f"{MEDIA}/0b2c3d4e5f60718293a4b5c6/{RELEASED_FILENAME}"
# Another table the page attaches, which this dataset does not read
OTHER_FILENAME = "elec_LA_stacked_2005-2025.csv"
OTHER = f"{MEDIA}/0c3d4e5f60718293a4b5c6d7/{OTHER_FILENAME}"
CSV = {"content-type": "text/csv"}
# The year the release adds
ADDED = 2026


def _fixture() -> bytes:
    return fixtures(asset=USE)[KEY].read_bytes()


def _release() -> bytes:
    # A year more: each area's 2025 row again, as 2026
    rows = _fixture().split(b"\r\n")
    later = [row.replace(b"2025,", b"2026,", 1) for row in rows if row[:5] == b"2025,"]
    return b"\r\n".join([*rows[:-1], *later, b""])


def _routes(*, page: Reply, files: dict[str, bytes]) -> Routes:
    replies = {
        url: [Reply(status=200, headers=CSV, body=body)] for url, body in files.items()
    }
    return Routes(replies={PAGE: [page], **replies})


def _first() -> Routes:
    return _routes(
        page=content_item(
            attachments=[
                attachment(filename=OTHER_FILENAME, url=OTHER, size=999),
                attachment(filename=FILENAME, url=FILE, size=len(_fixture())),
            ],
            updated="2025-12-18T09:30:11+00:00",
        ),
        files={FILE: _fixture()},
    )


def _graph(*, tmp_path: Path) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    name = f"{USE}.toml"
    (folder / name).write_bytes((DATASETS / name).read_bytes())
    return load_graph(directory=folder)


def _run(*, tmp_path: Path, routes: Routes, sleep: Sleeper) -> RunOutput:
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
            graph=_graph(tmp_path=tmp_path),
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            goldens=UNDECLARED,
            asked=EVERY_KEY,
            free_space=PLENTY,
        )


def _built(*, output: RunOutput) -> set[tuple[str, str]]:
    return {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    }


def test_a_run_finds_the_file_through_its_page_and_publishes_it(
    tmp_path: Path,
) -> None:
    routes = _first()

    output = _run(tmp_path=tmp_path, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(RAW, KEY), (USE, KEY)}
    assert routes.downloads() == [PAGE, FILE]
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=USE)[KEY] == read_golden(asset=USE).content[KEY]


def test_a_page_that_attaches_the_same_file_is_only_asked(tmp_path: Path) -> None:
    # Updated since, for another file it attaches, which this one does not read
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(
        page=content_item(
            attachments=[
                attachment(filename=OTHER_FILENAME, url=OTHER, size=1000),
                attachment(filename=FILENAME, url=FILE, size=len(_fixture())),
            ],
            updated="2026-05-05T10:09:49+00:00",
        ),
        files={FILE: _fixture()},
    )

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.results == ()
    assert routes.downloads() == [PAGE]


def test_a_release_is_found_by_its_new_url_and_published(tmp_path: Path) -> None:
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(
        page=content_item(
            attachments=[
                attachment(filename=OTHER_FILENAME, url=OTHER, size=1000),
                attachment(
                    filename=RELEASED_FILENAME, url=RELEASED, size=len(_release())
                ),
            ],
            updated="2026-12-17T09:30:02+00:00",
        ),
        files={RELEASED: _release()},
    )

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    # The raw key and the table built from it, two of a run's budget
    assert _built(output=again) == {(RAW, KEY), (USE, KEY)}
    # The page asked by the probe, then by the fetch, then the new file
    assert routes.downloads() == [PAGE, PAGE, RELEASED]
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset=USE)[KEY]
    assert published != read_golden(asset=USE).content[KEY]
    years = store.scan_object(content=published).collect()["year"]
    assert years.max() == ADDED
