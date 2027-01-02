import shutil
from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.core.graph import Graph, load_graph
from fryer.core.settings import Env, Settings
from fryer.core.workbook import WorkbookFormat
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built, Failed
from fryer.run.runner import run
from fryer.store.disk import DiskStore
from fryer.store.ledger_export import RunOutcome
from tests.clean.homes import COLUMNS, homes
from tests.clean.visits import MEDIA_TYPES
from tests.core.declarations import GOVUK_WIDE_SPREADSHEET, HOMES_PAGE
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.examples.test_govuk import TABLE_SHEET
from tests.examples.zipped import zip_folder
from tests.fetch.govuk_pages import content_item, workbook
from tests.fetch.local import Reply, Routes, Sleeper, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_runner import CODE, ROOMY

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import RunOutput

USE = "desnz.household_energy_expenditure"
RAW = f"raw.{USE}"
KEY = "all"
PAGE = (
    "https://www.gov.uk/api/content/government/statistical-data-sets/"
    "annual-domestic-energy-price-statistics"
)
MEDIA = "https://assets.publishing.service.gov.uk/media"
XLSX = MEDIA_TYPES["xlsx"]
# Each upload at a folder of its own id, under the same name each time
FILENAME = "table_261.xlsx"
FILE = f"{MEDIA}/0a1b2c3d4e5f60718293a4b5/{FILENAME}"
RELEASED = f"{MEDIA}/0b2c3d4e5f60718293a4b5c6/{FILENAME}"
# Another workbook the page attaches, which this dataset does not read
OTHER_FILENAME = "table_262.xlsx"
OTHER = f"{MEDIA}/0c3d4e5f60718293a4b5c6d7/{OTHER_FILENAME}"
# The fixture's last year, and the year the release adds
LAST, ADDED = 2025, 2026


def _workbook(*, folder: Path, into: Path) -> bytes:
    return zip_folder(folder=folder, to=into / f"{folder.name}.xlsx").read_bytes()


def _fixture(*, into: Path) -> bytes:
    return _workbook(folder=fixtures(asset=USE)[KEY], into=into)


def _release(*, into: Path) -> bytes:
    # A year more: the last year's row again, as the next
    folder = into / "released"
    shutil.copytree(fixtures(asset=USE)[KEY], folder)
    sheet = folder / TABLE_SHEET
    rows = sheet.read_text(encoding="utf-8").split("\n")
    at, last = next(
        (place, row) for place, row in enumerate(rows) if f"<v>{LAST}</v>" in row
    )
    number = last.partition('<row r="')[2].partition('"')[0]
    added = last.replace(f'{number}"', f'{int(number) + 1}"').replace(
        f"<v>{LAST}</v>", f"<v>{ADDED}</v>", 1
    )
    rows.insert(at + 1, added)
    sheet.write_text("\n".join(rows), encoding="utf-8")
    return _workbook(folder=folder, into=into)


def _routes(*, attached: str, files: dict[str, bytes]) -> Routes:
    page = content_item(
        attachments=[
            workbook(filename=OTHER_FILENAME, url=OTHER, size=999),
            workbook(filename=FILENAME, url=attached, size=len(files[attached])),
        ],
        updated="2026-06-29T09:30:00+00:00",
    )
    replies = {
        url: [Reply(status=200, headers={"content-type": XLSX}, body=body)]
        for url, body in files.items()
    }
    return Routes(replies={PAGE: [page], **replies})


def _graph(*, tmp_path: Path, name: str, text: str) -> Graph:
    # The one dataset, so no other source is asked
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    (folder / f"{name}.toml").write_text(text, encoding="utf-8")
    return load_graph(directory=folder)


def _declared(*, tmp_path: Path) -> Graph:
    text = (DATASETS / f"{USE}.toml").read_text(encoding="utf-8")
    return _graph(tmp_path=tmp_path, name=USE, text=text)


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


def _first(*, tmp_path: Path) -> Routes:
    return _routes(attached=FILE, files={FILE: _fixture(into=tmp_path)})


def test_a_run_finds_the_workbook_through_its_page_and_publishes_its_table(
    tmp_path: Path,
) -> None:
    routes = _first(tmp_path=tmp_path)
    graph = _declared(tmp_path=tmp_path)

    output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(RAW, KEY), (USE, KEY)}
    assert routes.downloads() == [PAGE, FILE]
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=USE)[KEY] == read_golden(asset=USE).content[KEY]


def test_a_page_that_attaches_the_same_workbook_is_only_asked(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _declared(tmp_path=tmp_path)
    _run(tmp_path=tmp_path, graph=graph, routes=_first(tmp_path=tmp_path), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _first(tmp_path=tmp_path)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.results == ()
    assert routes.downloads() == [PAGE]


def test_a_release_is_found_by_its_new_url_and_published(tmp_path: Path) -> None:
    sleep = sleeper()
    graph = _declared(tmp_path=tmp_path)
    _run(tmp_path=tmp_path, graph=graph, routes=_first(tmp_path=tmp_path), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    routes = _routes(attached=RELEASED, files={RELEASED: _release(into=tmp_path)})

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=again) == {(RAW, KEY), (USE, KEY)}
    # The page asked by the probe, then by the fetch, then the new workbook
    assert routes.downloads() == [PAGE, PAGE, RELEASED]
    store = DiskStore(location=tmp_path / "space")
    published = store.resolve(asset=USE)[KEY]
    assert published != read_golden(asset=USE).content[KEY]
    years = store.scan_object(content=published).collect()["year"]
    assert years.max() == ADDED


# A synthetic table of a column a year, its workbook attached by a page
HOMES = "example.homes"
HOMES_FILE = "https://data.example.org/media/0d4e5f60718293a4b5c6d7e8/homes_2026.xlsx"


def test_a_table_of_a_column_a_year_is_found_through_its_page_and_read_long(
    tmp_path: Path,
) -> None:
    # Its fetch passes over the flag, as ons_dataset's does, and the build
    # reads the table as a row for each area and year
    data = homes(form=WorkbookFormat.XLSX, columns=COLUMNS)
    page = content_item(
        attachments=[
            workbook(filename="homes_2026.xlsx", url=HOMES_FILE, size=len(data))
        ],
        updated="2026-06-29T09:30:00+00:00",
    )
    served = Reply(status=200, headers={"content-type": XLSX}, body=data)
    routes = Routes(replies={HOMES_PAGE: [page], HOMES_FILE: [served]})
    graph = _graph(tmp_path=tmp_path, name=HOMES, text=GOVUK_WIDE_SPREADSHEET)

    output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(f"raw.{HOMES}", KEY), (HOMES, KEY)}
    assert routes.downloads() == [HOMES_PAGE, HOMES_FILE]
    built = DiskStore(location=tmp_path / "space").scan(asset=HOMES).collect()
    rows = built.sort("area_code", "period").select("area_code", "period", "value")
    assert rows.rows() == [
        ("E99000001", 2015, 1200),
        ("E99000001", 2016, 1250),
        ("E99000001", 2017, 1300),
        ("E99000002", 2015, None),
        ("E99000002", 2016, None),
        ("E99000002", 2017, 655),
        ("E99000003", 2016, None),
        ("E99000003", 2017, None),
    ]


# Defra's eating out drinks, each of whose editions the page attaches beside
# those before it, each named by the day it was published
DRINKS = "defra.eating_out_purchases_by_volume"
FAMILY_FOOD = (
    "https://www.gov.uk/api/content/government/statistical-data-sets/"
    "family-food-datasets"
)
ODS = MEDIA_TYPES["ods"]
LAST_YEARS, THIS_YEARS = "UKEOCons_6Nov25.ods", "UKEOCons_17Sep26.ods"
# Next year's edition, named otherwise than those before it
RENAMED = "UKEOcons_16Sep27.ods"
NEWER = f"{MEDIA}/0e/{THIS_YEARS}"


def _editions(*, names: tuple[str, ...], into: Path) -> Routes:
    # Each edition served as the fixture is
    data = zip_folder(
        folder=fixtures(asset=DRINKS)[KEY], to=into / "drinks.ods"
    ).read_bytes()
    page = content_item(
        attachments=[
            {
                **workbook(filename=name, url=f"{MEDIA}/0e/{name}", size=1),
                "content_type": ODS,
            }
            for name in names
        ],
        updated="2026-11-16T13:30:39+00:00",
    )
    served = Reply(status=200, headers={"content-type": ODS}, body=data)
    return Routes(
        replies={
            FAMILY_FOOD: [page, page],
            **{f"{MEDIA}/0e/{name}": [served] for name in names},
        }
    )


def _drinks(*, tmp_path: Path) -> Graph:
    text = (DATASETS / f"{DRINKS}.toml").read_text(encoding="utf-8")
    return _graph(tmp_path=tmp_path, name=DRINKS, text=text)


def test_a_run_fetches_the_newest_edition_the_page_attaches(tmp_path: Path) -> None:
    routes = _editions(names=(THIS_YEARS, LAST_YEARS), into=tmp_path)

    output = _run(
        tmp_path=tmp_path,
        graph=_drinks(tmp_path=tmp_path),
        routes=routes,
        sleep=sleeper(),
    )

    assert output.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=output) == {(f"raw.{DRINKS}", KEY), (DRINKS, KEY)}
    # The older edition never asked for
    assert routes.downloads() == [FAMILY_FOOD, NEWER]
    store = DiskStore(location=tmp_path / "space")
    assert store.resolve(asset=DRINKS)[KEY] == read_golden(asset=DRINKS).content[KEY]


def test_an_edition_withdrawn_fails_the_run_and_readers_keep_it(tmp_path: Path) -> None:
    # This year's edition, then the page attaching last year's alone, as it
    # would were this year's withdrawn: last year's is not taken for the
    # newest, so readers are not put back on it
    sleep = sleeper()
    graph = _drinks(tmp_path=tmp_path)
    _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=_editions(names=(LAST_YEARS, THIS_YEARS), into=tmp_path),
        sleep=sleep,
    )
    store = DiskStore(location=tmp_path / "space")
    seen = store.resolve(asset=DRINKS)[KEY]
    sleep.clock.advance(by=timedelta(days=1))
    routes = _editions(names=(LAST_YEARS,), into=tmp_path)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.FAILED
    (failed,) = [result for result in again.results if isinstance(result, Failed)]
    assert (failed.asset, failed.key) == (f"raw.{DRINKS}", KEY)
    assert (
        f"of 2026-09-17 or later, the day of {NEWER}, which the key was last"
        " fetched from, its newest being of 2025-11-06"
    ) in failed.error
    # The page asked by the probe and by the fetch it sends for; last year's
    # edition never fetched
    assert routes.downloads() == [FAMILY_FOOD, FAMILY_FOOD]
    assert store.resolve(asset=DRINKS)[KEY] == seen


def test_an_edition_named_otherwise_fails_the_run_once_the_newest_is_too_old(
    tmp_path: Path,
) -> None:
    # This year's edition, then, in January 2028, next year's named otherwise,
    # which the page attaches beside those before it: this year's is then more
    # months before the clock's than the declaration allows, so the run fails
    # rather than go on reading it as the newest without a word
    sleep = sleeper()
    graph = _drinks(tmp_path=tmp_path)
    _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=_editions(names=(LAST_YEARS, THIS_YEARS), into=tmp_path),
        sleep=sleep,
    )
    store = DiskStore(location=tmp_path / "space")
    seen = store.resolve(asset=DRINKS)[KEY]
    sleep.clock.advance(by=timedelta(days=427))
    routes = _editions(names=(LAST_YEARS, THIS_YEARS, RENAMED), into=tmp_path)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.FAILED
    (failed,) = [result for result in again.results if isinstance(result, Failed)]
    assert (failed.asset, failed.key) == (f"raw.{DRINKS}", KEY)
    assert (
        "months before the clock's month, 2028-01, its newest being of 2026-09-17:"
        " an edition late, or one named otherwise"
    ) in failed.error
    assert routes.downloads() == [FAMILY_FOOD, FAMILY_FOOD]
    assert store.resolve(asset=DRINKS)[KEY] == seen
