from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built, Failed
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.examples.golden import DATASETS, declared_source, fixtures, read_golden
from tests.fetch.local import CSV, Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

INDEX = "land_registry.house_price_index_by_area"
RAW = f"raw.{INDEX}"
KEY = "all"
SOURCE = declared_source(asset=INDEX)


def _file(*, month: str) -> str:
    # Where the source puts the file of a month, as its declaration says
    params = SOURCE.params
    return f"{SOURCE.url}{params['filename_prefix']}{month}{params['filename_suffix']}"


# The clock starts on 1 November 2026, when September's file is the newest;
# October's is published on 16 December, and asked after the day after
NOVEMBER, OCTOBER, SEPTEMBER = (
    _file(month=month) for month in ("2026-11", "2026-10", "2026-09")
)
DECEMBER = _file(month="2026-12")
RELEASED = timedelta(days=46)
# The S3 ETag of each file, an MD5 of its parts
FIRST, SECOND = '"' + "a" * 32 + '-5"', '"' + "b" * 32 + '-5"'
# The month a release adds, for the kingdom, after the fixture's last
ADDED = "01/11/2026,Synthetic Kingdom,K99000001,271900,104.2,102.6,-0.3,0.9" + "," * 46


def _body(*, added: bool) -> bytes:
    text = fixtures(asset=INDEX)[KEY].read_text(encoding="ascii")
    return (text + f"{ADDED}\n" if added else text).encode("ascii")


def _routes(*, url: str, added: bool, etag: str) -> Routes:
    # The one month's file; every other month's answers 404, as the bucket does
    served = Reply(
        status=200, headers={"content-type": CSV, "etag": etag}, body=_body(added=added)
    )
    return Routes(replies={url: [served]})


def _first() -> Routes:
    return _routes(url=SEPTEMBER, added=False, etag=FIRST)


def _graph(*, tmp_path: Path) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    name = f"{INDEX}.toml"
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


def _asked(*, routes: Routes) -> list[tuple[str, str]]:
    return [
        (seen.method, seen.at)
        for seen in routes.seen
        if not seen.at.endswith("robots.txt")
    ]


def test_a_run_finds_the_newest_months_file_and_publishes_it(tmp_path: Path) -> None:
    routes = _first()

    output = _run(tmp_path=tmp_path, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(RAW, KEY), (INDEX, KEY)}
    # The clock's month and October not yet published, then September's
    # fetched
    assert _asked(routes=routes) == [
        ("HEAD", NOVEMBER),
        ("HEAD", OCTOBER),
        ("HEAD", SEPTEMBER),
        ("GET", SEPTEMBER),
    ]
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=INDEX)[KEY] == read_golden(asset=INDEX).content[KEY]


def test_the_same_newest_file_is_only_asked_after(tmp_path: Path) -> None:
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _first()

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.results == ()
    assert _asked(routes=routes) == [
        ("HEAD", NOVEMBER),
        ("HEAD", OCTOBER),
        ("HEAD", SEPTEMBER),
    ]


def test_a_new_months_file_is_found_by_its_url_and_published(tmp_path: Path) -> None:
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(), sleep=sleep)
    sleep.clock.advance(by=RELEASED)
    routes = _routes(url=OCTOBER, added=True, etag=SECOND)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    # The raw key and the table built from it, the whole series again
    assert _built(output=again) == {(RAW, KEY), (INDEX, KEY)}
    # The probe asks from December back to October, then the fetch does
    # again and fetches it
    assert _asked(routes=routes) == [
        ("HEAD", DECEMBER),
        ("HEAD", NOVEMBER),
        ("HEAD", OCTOBER),
        ("HEAD", DECEMBER),
        ("HEAD", NOVEMBER),
        ("HEAD", OCTOBER),
        ("GET", OCTOBER),
    ]
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset=INDEX)[KEY]
    assert published != read_golden(asset=INDEX).content[KEY]
    months = store.scan_object(content=published).collect()["month"]
    assert str(months.max()) == "2026-11-01"


def test_a_release_late_by_a_month_fails_the_fetch_and_keeps_what_is_held(
    tmp_path: Path,
) -> None:
    # On 1 February November's file is due, but October's is still the
    # newest: none of the four months asked, February back to November, is
    # there, so the probe fails, and the fetch it sends for fails as loudly
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=92))
    routes = _routes(url=OCTOBER, added=True, etag=SECOND)

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.FAILED
    (failed,) = [result for result in again.results if isinstance(result, Failed)]
    assert (failed.asset, failed.key) == (RAW, KEY)
    assert "for any month from 2027-02 back to 2026-11: each answered 404" in (
        failed.error
    )
    asked = [
        _file(month=month) for month in ("2027-02", "2027-01", "2026-12", "2026-11")
    ]
    assert [at for _, at in _asked(routes=routes)] == asked * 2
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=INDEX)[KEY] == read_golden(asset=INDEX).content[KEY]


def test_a_file_withdrawn_fails_the_run_and_readers_keep_it(tmp_path: Path) -> None:
    # September's, then October's, then October's answers 404, as a file
    # withdrawn would: September's, still held, is not taken for the newest,
    # so readers are not put back on the release before October's
    sleep = sleeper()
    _run(tmp_path=tmp_path, routes=_first(), sleep=sleep)
    sleep.clock.advance(by=RELEASED)
    _run(
        tmp_path=tmp_path,
        routes=_routes(url=OCTOBER, added=True, etag=SECOND),
        sleep=sleep,
    )
    store = DiskStore(location=tmp_path / "space")
    seen = store.resolve(asset=INDEX)[KEY]
    # October's, a month longer than September's
    assert seen != read_golden(asset=INDEX).content[KEY]
    sleep.clock.advance(by=timedelta(days=1))
    routes = _first()

    again = _run(tmp_path=tmp_path, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.FAILED
    (failed,) = [result for result in again.results if isinstance(result, Failed)]
    assert (failed.asset, failed.key) == (RAW, KEY)
    assert f"the month of {OCTOBER}, which the key was last fetched from" in (
        failed.error
    )
    # December back to October, by the probe and by the fetch it sends for;
    # September's is never asked after
    assert (
        _asked(routes=routes)
        == [("HEAD", DECEMBER), ("HEAD", NOVEMBER), ("HEAD", OCTOBER)] * 2
    )
    assert store.resolve(asset=INDEX)[KEY] == seen
