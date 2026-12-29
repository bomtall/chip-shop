import csv
import hashlib
import shutil
import tempfile
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import plan_command, run_command, verify_command
from fryer.cli.machine import Machine
from fryer.core.golden import Golden
from fryer.derive import price_paid as price_paid_module
from fryer.run import runner as runner_module
from fryer.run.code import UnsupportedError
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import Built, Held, KeyState, Reproduced
from fryer.store.disk import DiskStore
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    CheckRow,
    InputRow,
    RunOutcome,
    RunRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)
from fryer.validate import formats as formats_module
from fryer.validate.formats import Format
from fryer.validate.validator import ValidatorName
from tests.cli.commits import NO_COMMITS
from tests.cli.fixture import Served
from tests.examples.golden import (
    DATASETS,
    EXAMPLES,
    LISTING,
    fixtures,
    input_fixtures,
    read_golden,
)
from tests.examples.zipped import zip_folder
from tests.fetch.local import CSV, Reply, Routes, mock_transport, sleeper
from tests.run.goldens import UNDECLARED, FixedGoldens
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_discovery import RELEASES, SEARCH
from tests.run.test_runner import CODE, LAND_REGISTRY, RANGE, ROOMY

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.ids import ContentHash
    from fryer.run.code import Code
    from fryer.run.declared import Goldens
    from fryer.run.output import RunOutput
    from tests.fetch.local import Sleeper

BY_LSOA = "derived.price_paid_by_lsoa"
SALES = "land_registry.price_paid"
POSTCODES = "ons.postcode_directory"
RAW_SALES, RAW_POSTCODES = f"raw.{SALES}", f"raw.{POSTCODES}"
RELEASE = "2026-11"
SOLD = {
    key: path.read_bytes()
    for key, path in input_fixtures(asset=BY_LSOA, read=SALES).items()
}
GOLDEN = read_golden(asset=BY_LSOA).content
DERIVED_KEYS = {(BY_LSOA, key) for key in GOLDEN}
# The repo's own, which release nothing the example builds
WAIVERS = Path(__file__).parents[2] / "waivers.toml"
# A sale at a postcode the directory does not hold, one of fifteen in 2024
UNPLACED = (
    b'"{00000000-0000-4000-8000-000000000999}","199000","2024-06-20 00:00",'
    b'"QZ9 9ZZ","T","N","F","9","","NOWHERE ROAD","","EXAMPLETON",'
    b'"EXAMPLE DISTRICT","EXAMPLESHIRE","A","A"\n'
)


def _conserved(*, rows: float, total: float) -> str:
    # The reconciliations of the totals, each with the share it lets change
    return (
        '[[table.validators]]\nname = "rows_conserved"\n'
        'params = { column = "sales", base = "land_registry.price_paid",'
        f' max_change = {rows}, change = "share" }}\n\n'
        '[[table.validators]]\nname = "total_conserved"\n'
        'params = { column = "total_price", base = "land_registry.price_paid",'
        f' base_column = "price", max_change = {total}, change = "share" }}\n'
    )


# As declared, which a sale lost of 2024's fifteen fails: it is 6.7% of the
# sales and 5.3% of their value. Loose lets either through, tight neither
CONSERVED = _conserved(rows=0.01, total=0.02)
LOOSE, TIGHT = 0.1, 0.01
# Judged against the sales it read, and by no stored check
NOT_MULTIPLIED = (
    '[[table.validators]]\nname = "rows_not_multiplied"\n'
    'params = { driving = "land_registry.price_paid" }\n'
)


def _declared(*, name: str) -> str:
    return (DATASETS / f"{name}.toml").read_text(encoding="utf-8")


def _datasets(*, folder: Path, by_lsoa: str) -> Path:
    # The sales of the derived example's years, the directory as declared, and
    # the derived asset as given
    folder.mkdir()
    sales = _declared(name=SALES)
    assert RANGE in sales
    listed = ", ".join(f'"{key}"' for key in SOLD)
    (folder / f"{SALES}.toml").write_text(
        sales.replace(RANGE, f'kind = "static"\nvalues = [{listed}]\n'),
        encoding="utf-8",
    )
    (folder / f"{POSTCODES}.toml").write_text(
        _declared(name=POSTCODES), encoding="utf-8"
    )
    (folder / f"{BY_LSOA}.toml").write_text(by_lsoa, encoding="utf-8")
    return folder


def _tagged(*, data: bytes, media_type: str) -> Reply:
    # Tagged by what it holds, so a probe finds a change as the sources' do
    etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
    return Reply(
        status=200, headers={"content-type": media_type, "etag": etag}, body=data
    )


def _asked(*, key: str) -> str:
    # Where a year of sales is asked for, before it is moved
    return f"http://prod.{LAND_REGISTRY}/pp-{key}.csv"


def _routes(*, sold: Mapping[str, bytes], directory: Mapping[str, bytes]) -> Routes:
    replies = {
        SEARCH: [
            Reply(
                status=200,
                headers={"content-type": "application/json"},
                body=(EXAMPLES / POSTCODES / LISTING).read_bytes(),
            )
        ],
        **{
            RELEASES[key]: [_tagged(data=data, media_type="application/zip")]
            for key, data in directory.items()
        },
    }
    for key, data in sold.items():
        asked = _asked(key=key)
        moved = f"http://prod1.{LAND_REGISTRY}/pp-{key}.csv"
        replies[asked] = [Reply(status=301, headers={"location": moved})]
        replies[moved] = [_tagged(data=data, media_type=CSV)]
    return Routes(replies=replies)


def _directory(*, tmp_path: Path, moved: bool) -> dict[str, bytes]:
    # Each release of the directory example as served, or with Q1 1AA moved to
    # another area in the newest, the one the areas are placed by
    with tempfile.TemporaryDirectory(dir=tmp_path) as work:
        served = {}
        for key, release in fixtures(asset=POSTCODES).items():
            folder = Path(work) / key
            shutil.copytree(release, folder)
            if moved and key == RELEASE:
                _move(path=folder / "Data" / "ONSPD_NOV_2026_UK.csv")
            served[key] = zip_folder(
                folder=folder, to=Path(work) / f"{key}.zip"
            ).read_bytes()
        return served


def _move(*, path: Path) -> None:
    with path.open(encoding="utf-8", newline="") as reading:
        rows = list(csv.DictReader(reading))
    [row] = [row for row in rows if row["pcds"] == "Q1 1AA"]
    assert row["lsoa21cd"] == "W01999001"
    row["lsoa21cd"] = "W01999002"
    with path.open("w", encoding="utf-8", newline="") as writing:
        written = csv.DictWriter(writing, fieldnames=list(rows[0]))
        written.writeheader()
        written.writerows(rows)


def _machine(  # noqa: PLR0913 - what a night's run is given
    *,
    tmp_path: Path,
    sleep: Sleeper,
    routes: Routes,
    datasets: Path,
    code: Code,
    goldens: Goldens,
) -> Machine:
    return Machine(
        environ={
            "FRYER_ENV": "dev",
            "FRYER_PATH_WRITE": str(tmp_path / "space"),
            "FRYER_MIN_FREE_BYTES": str(HEADROOM),
        },
        user="someone",
        clock=sleep.clock,
        sleep=sleep,
        transport=lambda: mock_transport(routes=routes),
        datasets=datasets,
        waivers=WAIVERS,
        code=lambda: code,
        goldens=goldens,
        commits=NO_COMMITS,
        console=CONSOLE,
        serve=Served(),
        free_space=PLENTY,
    )


def _night(*, machine: Machine) -> RunOutput:
    # A day after the last, as a scheduled run is
    machine.sleep(duration=timedelta(days=1))
    return run_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)


def _planned(*, machine: Machine) -> dict[tuple[str, str], KeyState]:
    output = plan_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)
    return {(each.asset, each.key): each.state for each in output.keys}


def _built(*, output: RunOutput) -> dict[tuple[str, str], ContentHash]:
    return {
        (result.asset, result.key): result.content_hash
        for result in output.results
        if isinstance(result, Built)
    }


def _resolved(*, tmp_path: Path, asset: str) -> dict[str, ContentHash]:
    return dict(DiskStore(location=tmp_path / "space").resolve(asset=asset))


def _ledger(*, tmp_path: Path) -> Ledger:
    return Ledger(folder=tmp_path / "space" / runner_module.LEDGER)


def _first(*, tmp_path: Path, by_lsoa: str, sold: Mapping[str, bytes]) -> Machine:
    # A machine whose first night has published the example, as declared
    sleep = sleeper()
    machine = _machine(
        tmp_path=tmp_path,
        sleep=sleep,
        routes=_routes(sold=sold, directory=_directory(tmp_path=tmp_path, moved=False)),
        datasets=_datasets(folder=tmp_path / "datasets", by_lsoa=by_lsoa),
        code=CODE,
        goldens=UNDECLARED,
    )
    _night(machine=machine)
    return machine


def _again(
    *, machine: Machine, routes: Routes, code: Code, goldens: Goldens
) -> Machine:
    # The same machine on a later night, given what changed by then
    return replace(
        machine,
        transport=lambda: mock_transport(routes=routes),
        code=lambda: code,
        goldens=goldens,
    )


def _example_routes(*, tmp_path: Path) -> Routes:
    return _routes(sold=SOLD, directory=_directory(tmp_path=tmp_path, moved=False))


def test_a_run_builds_price_paid_by_area_from_what_it_reads(tmp_path: Path) -> None:
    sleep = sleeper()
    machine = _machine(
        tmp_path=tmp_path,
        sleep=sleep,
        routes=_example_routes(tmp_path=tmp_path),
        datasets=_datasets(
            folder=tmp_path / "datasets", by_lsoa=_declared(name=BY_LSOA)
        ),
        code=CODE,
        goldens=UNDECLARED,
    )

    first = _night(machine=machine)
    second = _night(machine=machine)

    assert first.run.outcome == RunOutcome.SUCCEEDED
    built = _built(output=first)
    # Each year of sales is built before the area it is counted in
    assert list(built)[-2:] == [(BY_LSOA, "2024"), (BY_LSOA, "2023")]
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)
    # Each key records what it read: its year of sales and the newest directory
    inputs = {
        (row.input_asset, row.input_key, row.input_content_hash)
        for row in _ledger(tmp_path=tmp_path).read(row_type=InputRow)
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.asset == BY_LSOA
        and version.key == "2024"
        and row.data_id == version.data_id
    }
    assert inputs == {
        (SALES, "2024", built[SALES, "2024"]),
        (POSTCODES, RELEASE, built[POSTCODES, RELEASE]),
    }
    assert second.results == ()
    assert set(_planned(machine=machine).values()) == {KeyState.CURRENT}


def test_a_past_run_of_derived_keys_is_rebuilt_from_what_it_read_and_matches(
    tmp_path: Path,
) -> None:
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    [first] = _ledger(tmp_path=tmp_path).read(row_type=RunRow)

    output = verify_command(machine=machine, run=first.run)

    # Every table key, the derived ones too, rebuilt from the tables they read
    outcomes = {(each.asset, each.key): each.outcome for each in output.keys}
    assert set(outcomes) >= DERIVED_KEYS
    assert set(outcomes.values()) == {Reproduced.MATCHED}


def test_a_derived_index_is_refused_before_anything_is_fetched(
    tmp_path: Path,
) -> None:
    # A declaration may give an index built from others, which no runner builds
    declared = _declared(name=BY_LSOA)
    index = declared.partition("\n[table]")[0].replace(
        'build = "', 'format = "index"\nbuild = "', 1
    )
    routes = _example_routes(tmp_path=tmp_path)
    machine = _machine(
        tmp_path=tmp_path,
        sleep=sleeper(),
        routes=routes,
        datasets=_datasets(folder=tmp_path / "datasets", by_lsoa=index),
        code=CODE,
        goldens=UNDECLARED,
    )

    with pytest.raises(UnsupportedError) as raised:
        _night(machine=machine)

    assert f"{BY_LSOA} is an index, which no runner builds yet" in str(raised.value)
    # Only the directory's releases were listed, to know its keys; no key's
    # data was fetched, and no run was opened
    assert SEARCH in {seen.at for seen in routes.seen}
    assert not [
        seen
        for seen in routes.seen
        if seen.at in {*RELEASES.values(), *(_asked(key=key) for key in SOLD)}
    ]
    assert not (tmp_path / "space" / runner_module.LEDGER).exists()


def test_new_sales_rebuild_the_year_they_are_in_and_nothing_else(
    tmp_path: Path,
) -> None:
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    revised = {**SOLD, "2024": SOLD["2024"].replace(b'"224000"', b'"224500"', 1)}
    tonight = _again(
        machine=machine,
        routes=_routes(
            sold=revised, directory=_directory(tmp_path=tmp_path, moved=False)
        ),
        code=CODE,
        goldens=UNDECLARED,
    )

    second = _night(machine=tonight)

    built = _built(output=second)
    assert set(built) == {(RAW_SALES, "2024"), (SALES, "2024"), (BY_LSOA, "2024")}
    assert second.run.outcome == RunOutcome.SUCCEEDED
    # Published at once, as only its data changed
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == {
        "2023": GOLDEN["2023"],
        "2024": built[BY_LSOA, "2024"],
    }
    assert built[BY_LSOA, "2024"] != GOLDEN["2024"]
    assert set(_planned(machine=tonight).values()) == {KeyState.CURRENT}


def test_a_new_directory_rebuilds_every_year_it_places(tmp_path: Path) -> None:
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    tonight = _again(
        machine=machine,
        routes=_routes(sold=SOLD, directory=_directory(tmp_path=tmp_path, moved=True)),
        code=CODE,
        goldens=UNDECLARED,
    )

    second = _night(machine=tonight)

    built = _built(output=second)
    assert set(built) == {(RAW_POSTCODES, RELEASE), (POSTCODES, RELEASE), *DERIVED_KEYS}
    resolved = _resolved(tmp_path=tmp_path, asset=BY_LSOA)
    assert all(resolved[key] != GOLDEN[key] for key in GOLDEN)
    assert set(_planned(machine=tonight).values()) == {KeyState.CURRENT}


def _relabelled(*, datasets: Path) -> Path:
    # A change of the sales' config that changes their rows, but no column
    # the areas are counted from
    folder = datasets.parent / "relabelled"
    shutil.copytree(datasets, folder)
    path = folder / f"{SALES}.toml"
    text = path.read_text(encoding="utf-8")
    assert text.count('Y = "new"') == 1
    path.write_text(text.replace('Y = "new"', 'Y = "new_build"'), encoding="utf-8")
    return folder


def test_a_change_of_logic_upstream_rebuilds_the_areas_once_it_is_promoted(
    tmp_path: Path,
) -> None:
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    published = _resolved(tmp_path=tmp_path, asset=SALES)
    declared = FixedGoldens(
        now_held={SALES: Golden(content={"2024": "a" * 64})},
        commits={CODE.git_sha: {SALES: Golden(content={"2024": "b" * 64})}},
    )
    relabelled = replace(
        _again(
            machine=machine,
            routes=_example_routes(tmp_path=tmp_path),
            code=CODE,
            goldens=declared,
        ),
        datasets=_relabelled(datasets=machine.datasets),
    )

    rebuilt = _night(machine=relabelled)
    seen_after_the_rebuild = _resolved(tmp_path=tmp_path, asset=SALES)
    promoted = _night(machine=relabelled)

    # The sales are rebuilt for promotion to compare, and readers see no
    # change, so the areas are not rebuilt from them yet
    assert set(_built(output=rebuilt)) == {(SALES, key) for key in SOLD}
    assert seen_after_the_rebuild == published
    # Once promoted, what reads them is built from them the same run, and
    # published at once, as its own logic did not change
    assert set(_built(output=promoted)) == {
        *((SALES, key) for key in SOLD),
        *DERIVED_KEYS,
    }
    assert _resolved(tmp_path=tmp_path, asset=SALES) != published
    # Built from the sales as promoted
    ledger = _ledger(tmp_path=tmp_path)
    tonight = {
        version.data_id
        for version in ledger.read(row_type=VersionRow)
        if version.asset == BY_LSOA and version.run == promoted.run.run
    }
    read = {
        row.input_content_hash
        for row in ledger.read(row_type=InputRow)
        if row.data_id in tonight and row.input_asset == SALES
    }
    assert read == set(_resolved(tmp_path=tmp_path, asset=SALES).values())
    assert set(_planned(machine=relabelled).values()) == {KeyState.CURRENT}


def _changed_source(*, tmp_path: Path) -> Code:
    # The build's module changed, which changes the areas' code hash alone
    source = tmp_path / "source"
    shutil.copytree(CODE.source / "fryer", source / "fryer")
    path = source / "fryer" / "derive" / "price_paid.py"
    path.write_text(path.read_text(encoding="utf-8") + "\nX = 1\n", encoding="utf-8")
    return CODE.model_copy(update={"source": source})


def test_a_change_of_the_build_that_changes_nothing_rebuilds_the_areas_and_aliases(
    tmp_path: Path,
) -> None:
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    refactored = _again(
        machine=machine,
        routes=_example_routes(tmp_path=tmp_path),
        code=_changed_source(tmp_path=tmp_path),
        goldens=UNDECLARED,
    )

    planned = _planned(machine=refactored)
    rebuilt = _night(machine=refactored)
    aliased = _night(machine=refactored)

    # The plan says what the run then does
    assert {ref for ref, state in planned.items() if state == KeyState.STALE} == (
        DERIVED_KEYS
    )
    assert set(_built(output=rebuilt)) == DERIVED_KEYS
    assert aliased.results == ()
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)
    assert {
        version.key
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.asset == BY_LSOA and version.status == VersionStatus.ALIASED
    } == set(GOLDEN)
    assert set(_planned(machine=refactored).values()) == {KeyState.CURRENT}


def _verifying(*, verify: str) -> str:
    # The areas as declared, with the proof level given
    declared = _declared(name=BY_LSOA)
    assert declared.count('\nbuild = "') == 1
    return declared.replace('\nbuild = "', f'\nverify = "{verify}"\nbuild = "')


def _rebuilt(*, tmp_path: Path, output: RunOutput) -> set[tuple[str, str]]:
    return {
        (step.asset, step.key)
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == output.run.run
        and step.action == StepAction.BUILD
        and step.asset is not None
        and step.key is not None
    }


def _aliased(*, tmp_path: Path) -> set[str]:
    return {
        version.key
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.asset == BY_LSOA and version.status == VersionStatus.ALIASED
    }


def test_a_change_of_the_build_proved_by_one_year_aliases_every_year(
    tmp_path: Path,
) -> None:
    machine = _first(tmp_path=tmp_path, by_lsoa=_verifying(verify="keys:1"), sold=SOLD)
    refactored = _again(
        machine=machine,
        routes=_example_routes(tmp_path=tmp_path),
        code=_changed_source(tmp_path=tmp_path),
        goldens=UNDECLARED,
    )

    sampled = _night(machine=refactored)
    aliased = _night(machine=refactored)

    # One year is rebuilt from the tables it reads, as readers see them
    ((asset, key),) = _rebuilt(tmp_path=tmp_path, output=sampled)
    assert asset == BY_LSOA
    assert key in GOLDEN
    # It came out the same, so the other year is aliased with no rebuild
    assert _rebuilt(tmp_path=tmp_path, output=aliased) == set()
    assert aliased.run.outcome == RunOutcome.SUCCEEDED
    assert _aliased(tmp_path=tmp_path) == set(GOLDEN)
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)
    assert set(_planned(machine=refactored).values()) == {KeyState.CURRENT}


def test_a_change_of_the_build_trusted_to_its_examples_rebuilds_no_year(
    tmp_path: Path,
) -> None:
    machine = _first(
        tmp_path=tmp_path, by_lsoa=_verifying(verify="examples"), sold=SOLD
    )
    refactored = _again(
        machine=machine,
        routes=_example_routes(tmp_path=tmp_path),
        code=_changed_source(tmp_path=tmp_path),
        goldens=UNDECLARED,
    )

    aliased = _night(machine=refactored)

    assert _rebuilt(tmp_path=tmp_path, output=aliased) == set()
    assert aliased.run.outcome == RunOutcome.SUCCEEDED
    assert _aliased(tmp_path=tmp_path) == set(GOLDEN)
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)


# The build as the checkout has it, before a test changes it
BY_LSOA_BUILD = price_paid_module.by_lsoa


def _with_another_median(
    *, price_paid: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    built = BY_LSOA_BUILD(price_paid=price_paid, postcode_directory=postcode_directory)
    return built.with_columns(pl.col("median_price") + 1)


def _changed_build(
    *, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, goldens: Goldens
) -> tuple[StepRow, RunOutput]:
    # A night that rebuilds the areas with a build that changes them, and the
    # next, which decides their promotion
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    monkeypatch.setattr(price_paid_module, "by_lsoa", _with_another_median)
    changed = _again(
        machine=machine,
        routes=_example_routes(tmp_path=tmp_path),
        code=_changed_source(tmp_path=tmp_path),
        goldens=goldens,
    )
    _night(machine=changed)
    decided = _night(machine=changed)
    [promote] = [
        step
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.action == StepAction.PROMOTE and step.run == decided.run.run
    ]
    return promote, decided


def test_a_change_of_the_build_that_changes_the_areas_is_held_undeclared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    promote, decided = _changed_build(
        tmp_path=tmp_path, monkeypatch=monkeypatch, goldens=UNDECLARED
    )

    assert promote.outcome == StepOutcome.HELD
    assert decided.run.outcome == RunOutcome.HELD
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)


def test_a_change_of_the_build_that_changes_the_areas_is_promoted_declared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its golden changed since the commit that built what readers see
    declared = FixedGoldens(
        now_held={BY_LSOA: Golden(content={"2024": "a" * 64})},
        commits={CODE.git_sha: {BY_LSOA: Golden(content=dict(GOLDEN))}},
    )

    promote, decided = _changed_build(
        tmp_path=tmp_path, monkeypatch=monkeypatch, goldens=declared
    )

    assert promote.outcome == StepOutcome.SUCCEEDED
    assert decided.run.outcome == RunOutcome.SUCCEEDED
    resolved = _resolved(tmp_path=tmp_path, asset=BY_LSOA)
    assert all(resolved[key] != GOLDEN[key] for key in GOLDEN)


def test_a_year_that_loses_sales_to_the_directory_is_held(tmp_path: Path) -> None:
    sold = {**SOLD, "2024": SOLD["2024"] + UNPLACED}

    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=sold)

    # The sales themselves pass, and are published; the areas of that year,
    # one sale short, are held, and readers see none of it
    assert set(_resolved(tmp_path=tmp_path, asset=SALES)) == set(SOLD)
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == {"2023": GOLDEN["2023"]}
    failed = {
        (check.validator, check.measured)
        for check in _ledger(tmp_path=tmp_path).read(row_type=CheckRow)
        if not check.passed
    }
    assert failed == {
        (ValidatorName.ROWS_CONSERVED, "14"),
        (ValidatorName.TOTAL_CONSERVED, repr(sum(_prices(data=SOLD["2024"])))),
    }
    assert _planned(machine=machine)[BY_LSOA, "2024"] == KeyState.FAILED


def _prices(*, data: bytes) -> list[int]:
    return [int(line.split(b'","')[1]) for line in data.splitlines()]


def test_a_held_key_judged_again_by_its_rows_is_judged_against_its_inputs(
    tmp_path: Path,
) -> None:
    sold = {**SOLD, "2024": SOLD["2024"] + UNPLACED}
    declared = _declared(name=BY_LSOA)
    assert CONSERVED in declared
    machine = _first(tmp_path=tmp_path, by_lsoa=declared, sold=sold)
    # The totals no longer judged, and a validator of the rows not judged
    # before, so only judging the stored rows again can release the key
    tonight = _declaring(
        machine=machine, by_lsoa=declared.replace(CONSERVED, NOT_MULTIPLIED)
    )

    released = _night(machine=tonight)

    assert [(result.asset, result.key) for result in released.results] == [
        (BY_LSOA, "2024")
    ]
    assert not [result for result in released.results if isinstance(result, Held)]
    # No build: the key held is published as it was stored
    assert not [
        step
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == released.run.run and step.action == StepAction.BUILD
    ]
    [multiplied] = [
        check
        for check in _ledger(tmp_path=tmp_path).read(row_type=CheckRow)
        if check.validator == ValidatorName.ROWS_NOT_MULTIPLIED
    ]
    # Its thirteen areas and months, against the fifteen sales it was built
    # from, which a key judged with no inputs could not be measured against
    assert (multiplied.passed, multiplied.measured) == (True, "13")
    assert "at most 15 rows" in multiplied.expected
    assert "2024" in _resolved(tmp_path=tmp_path, asset=BY_LSOA)


def _declaring(*, machine: Machine, by_lsoa: str) -> Machine:
    # The same machine, with the areas declared otherwise since
    datasets = machine.datasets.parent / "declared_since"
    shutil.copytree(machine.datasets, datasets)
    (datasets / f"{BY_LSOA}.toml").write_text(by_lsoa, encoding="utf-8")
    return replace(machine, datasets=datasets)


def _soon(*, machine: Machine) -> RunOutput:
    # Within the backoff of a key held the night before, so only judging what
    # was kept can release it: none is built again
    machine.sleep(duration=timedelta(minutes=30))
    return run_command(machine=machine, budget=ROOMY, asked=EVERY_KEY)


def _held_areas(*, tmp_path: Path) -> dict[str, ContentHash]:
    return {
        version.key: version.content_hash
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.asset == BY_LSOA and version.status == VersionStatus.HELD
    }


def _run_rows(
    *, tmp_path: Path, output: RunOutput
) -> list[StepRow | VersionRow | CheckRow]:
    # Every step, version and check the run recorded
    ledger = _ledger(tmp_path=tmp_path)
    return [
        row
        for row_type in (StepRow, VersionRow, CheckRow)
        for row in ledger.read(row_type=row_type)
        if row.run == output.run.run
    ]


def _released_unbuilt(*, tmp_path: Path, output: RunOutput) -> set[str]:
    # The areas a run published with no build of them
    assert not [
        row
        for row in _run_rows(tmp_path=tmp_path, output=output)
        if isinstance(row, StepRow) and row.action == StepAction.BUILD
    ]
    assert not [result for result in output.results if isinstance(result, Held)]
    return {key for asset, key in _built(output=output) if asset == BY_LSOA}


@pytest.mark.parametrize(
    ("held_by", "loosened", "measured"),
    [
        pytest.param(
            _conserved(rows=TIGHT, total=LOOSE),
            ValidatorName.ROWS_CONSERVED,
            "14",
            id="rows_conserved",
        ),
        pytest.param(
            _conserved(rows=LOOSE, total=TIGHT),
            ValidatorName.TOTAL_CONSERVED,
            repr(sum(_prices(data=SOLD["2024"]))),
            id="total_conserved",
        ),
    ],
)
def test_a_held_key_is_released_once_its_check_of_the_rows_is_loosened(
    tmp_path: Path, held_by: str, loosened: ValidatorName, measured: str
) -> None:
    sold = {**SOLD, "2024": SOLD["2024"] + UNPLACED}
    declared = _declared(name=BY_LSOA)
    machine = _first(
        tmp_path=tmp_path, by_lsoa=declared.replace(CONSERVED, held_by), sold=sold
    )
    assert set(_held_areas(tmp_path=tmp_path)) == {"2024"}
    # Outside the data id, so the key is never built again for it
    tonight = _declaring(
        machine=machine,
        by_lsoa=declared.replace(CONSERVED, _conserved(rows=LOOSE, total=LOOSE)),
    )

    released = _soon(machine=tonight)

    assert _released_unbuilt(tmp_path=tmp_path, output=released) == {"2024"}
    [check] = [
        row
        for row in _run_rows(tmp_path=tmp_path, output=released)
        if isinstance(row, CheckRow) and row.validator == loosened
    ]
    # Measured against the sales it was built from, which a key judged with
    # no inputs could not be
    assert (check.passed, check.measured) == (True, measured)
    assert _planned(machine=tonight)[BY_LSOA, "2024"] == KeyState.CURRENT


def test_a_held_key_is_released_once_its_format_takes_a_shape_it_holds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Before Wales's areas were a shape of the code
    shapes = vars(formats_module)["_SHAPES"]
    monkeypatch.setitem(shapes, Format.LSOA_OR_DATA_ZONE, ("E01999999",))
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=SOLD)
    held = _held_areas(tmp_path=tmp_path)
    assert held
    assert {
        row.validator
        for row in _ledger(tmp_path=tmp_path).read(row_type=CheckRow)
        if not row.passed
    } == {ValidatorName.TEXT_FORMAT}
    monkeypatch.undo()

    released = _soon(machine=machine)

    assert _released_unbuilt(tmp_path=tmp_path, output=released) == set(held)
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)
    assert set(_planned(machine=machine).values()) == {KeyState.CURRENT}


def test_a_key_still_held_once_its_rows_are_judged_again_records_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sold = {**SOLD, "2024": SOLD["2024"] + UNPLACED}
    machine = _first(tmp_path=tmp_path, by_lsoa=_declared(name=BY_LSOA), sold=sold)
    held = _held_areas(tmp_path=tmp_path)
    planned = _planned(machine=machine)
    scanned: list[ContentHash] = []
    scan = DiskStore.scan_object

    def counted(store: DiskStore, *, content: ContentHash) -> pl.LazyFrame:
        scanned.append(content)
        return scan(store, content=content)

    monkeypatch.setattr(DiskStore, "scan_object", counted)

    again = _soon(machine=machine)

    # Its rows read once, as stored, and judged as they were
    assert scanned.count(held["2024"]) == 1
    assert again.results == ()
    assert again.run.outcome == RunOutcome.HELD
    # No validate step, version or check: the hold stays as it was recorded
    assert all(
        isinstance(row, StepRow) and row.action in {StepAction.PROBE, StepAction.PLAN}
        for row in _run_rows(tmp_path=tmp_path, output=again)
    )
    assert _held_areas(tmp_path=tmp_path) == held
    assert _planned(machine=machine) == planned


def _killed(*_: object, **__: object) -> None:
    raise KeyboardInterrupt


def test_a_run_killed_building_the_areas_is_finished_by_the_next(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleep = sleeper()
    machine = _machine(
        tmp_path=tmp_path,
        sleep=sleep,
        routes=_example_routes(tmp_path=tmp_path),
        datasets=_datasets(
            folder=tmp_path / "datasets", by_lsoa=_declared(name=BY_LSOA)
        ),
        code=CODE,
        goldens=UNDECLARED,
    )
    with monkeypatch.context() as patched:
        patched.setattr(runner_module, "derive_key", _killed)
        with pytest.raises(KeyboardInterrupt):
            _night(machine=machine)
    routes = _example_routes(tmp_path=tmp_path)
    tonight = _again(machine=machine, routes=routes, code=CODE, goldens=UNDECLARED)

    finished = _night(machine=tonight)

    assert finished.run.outcome == RunOutcome.SUCCEEDED
    # Only the listing is asked for again: what was saved is taken up
    assert routes.downloads() == [SEARCH]
    built_again = {
        step.asset
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == finished.run.run and step.action == StepAction.BUILD
    }
    assert built_again == {BY_LSOA}
    assert _resolved(tmp_path=tmp_path, asset=BY_LSOA) == dict(GOLDEN)
