from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.budget import Budget
from fryer.run.code import Code
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built, Held
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from fryer.validate.validator import ValidatorName
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.examples.zipped import served
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.run.output import RunOutput

CRIME = "police.street_crime"
RAW = f"raw.{CRIME}"
FIXTURES = fixtures(asset=CRIME)
GOLDEN = read_golden(asset=CRIME).content
# The declaration lists every month since the first archive; a run on the
# fixture expects only the months the fixture holds, so its keys are given as
# static values in place of the range
KEYS, TABLE = "[keys]\n", "\n[table]\n"
CODE = Code(
    source=Path(__file__).parents[2] / "src",
    environment_hash="e" * 64,
    git_sha="0" * 40,
    git_dirty=False,
    image_digest=None,
)
ROOMY = Budget(keys=100, bytes=10**9, duration=timedelta(hours=1), spend_gbp=0.0)
# As the bucket served them on 2026-12-22: older archives as bytes, newer as zips
SERVED_AS = {"2016-03": "binary/octet-stream", "2024-05": "application/zip"}


def _graph(*, tmp_path: Path) -> Graph:
    text = (DATASETS / f"{CRIME}.toml").read_text(encoding="utf-8")
    before, _, rest = text.partition(KEYS)
    _, _, after = rest.partition(TABLE)
    listed = ", ".join(f'"{key}"' for key in FIXTURES)
    static = f'kind = "static"\nvalues = [{listed}]\n'
    folder = tmp_path / "datasets"
    folder.mkdir()
    (folder / f"{CRIME}.toml").write_text(
        f"{before}{KEYS}{static}{TABLE}{after}", encoding="utf-8"
    )
    return load_graph(directory=folder)


def _routes(*, archives: Mapping[str, bytes]) -> Routes:
    # Each archive at its page's url, which moves it to the bucket
    replies: dict[str, list[Reply]] = {}
    for key, data in archives.items():
        page = f"https://data.police.uk/data/archive/{key}.zip"
        bucket = f"https://policeuk-data.s3.amazonaws.com/archive/{key}.zip"
        replies[page] = [Reply(status=302, headers={"location": bucket})]
        served_as = {"content-type": SERVED_AS[key]}
        replies[bucket] = [Reply(status=200, headers=served_as, body=data)]
    return Routes(replies=replies)


def _archives(*, tmp_path: Path) -> dict[str, bytes]:
    folder = tmp_path / "zipped"
    folder.mkdir()
    return {
        key: served(raw=raw, into=folder).read_bytes() for key, raw in FIXTURES.items()
    }


def _run(*, tmp_path: Path, archives: Mapping[str, bytes]) -> RunOutput:
    return _run_with(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path),
        routes=_routes(archives=archives),
        sleep=sleeper(),
    )


def _run_with(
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
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
        )


def test_a_run_publishes_each_month_of_the_fixture_from_its_zip(
    tmp_path: Path,
) -> None:
    archives = _archives(tmp_path=tmp_path)

    output = _run(tmp_path=tmp_path, archives=archives)

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert {
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Built)
    } == {(asset, key) for asset in (RAW, CRIME) for key in FIXTURES}
    store = DiskStore(location=tmp_path / "space")
    assert dict(store.resolve(asset=CRIME)) == GOLDEN
    # Each zip is kept whole, as served, with what the build did not read
    for key, held in store.resolve(asset=RAW).items():
        with store.open_raw(content=held) as stream:
            assert stream.read() == archives[key]


def test_a_zip_cut_off_is_held_and_its_month_not_built(tmp_path: Path) -> None:
    archives = _archives(tmp_path=tmp_path)
    whole = archives["2024-05"]
    archives["2024-05"] = whole[: len(whole) * 3 // 4]

    output = _run(tmp_path=tmp_path, archives=archives)

    held = [result for result in output.results if isinstance(result, Held)]
    assert [(each.asset, each.key) for each in held] == [(RAW, "2024-05")]
    assert {check.validator for check in held[0].failed_checks} == {
        ValidatorName.RAW_ZIP_MEMBERS,
        ValidatorName.RAW_ZIP_FIELD_COUNT,
    }
    store = DiskStore(location=tmp_path / "space")
    assert dict(store.resolve(asset=CRIME)) == {"2016-03": GOLDEN["2016-03"]}


def test_an_archive_the_bucket_still_serves_is_only_asked_after(
    tmp_path: Path,
) -> None:
    archives = _archives(tmp_path=tmp_path)
    graph = _graph(tmp_path=tmp_path)
    sleep = sleeper()
    _run_with(
        tmp_path=tmp_path, graph=graph, routes=_routes(archives=archives), sleep=sleep
    )
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(archives=archives)

    again = _run_with(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.results == ()
    # Each asked after with a HEAD, at both hops, and found the same size
    assert routes.downloads() == []
    assert {seen.method for seen in routes.seen if seen.at.endswith(".zip")} == {"HEAD"}
