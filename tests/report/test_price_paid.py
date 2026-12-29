from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.analysis.pin import pin_note
from fryer.cli.checkout import CHECKOUT
from fryer.read import read
from fryer.report import price_paid, price_paid_by_year
from fryer.store.exported import exported
from tests.analysis.reading import read_from
from tests.analysis.test_price_paid import SALES as SOME_SALES
from tests.cli.fixture import FIXTURES, SALES, fixture_datasets
from tests.cli.repo import git
from tests.fetch.local import START
from tests.ui.dashboard_space import LATER, copied, dashboard_space, fewer_rows
from tests.ui.house_prices_space import sold_replies

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime
    from pathlib import Path

    import pytest

    from fryer.core.declaration import Key
    from fryer.core.ids import RunId
    from fryer.store.exported import Exported

REPORT = "report.price_paid_by_year"


def _space(*, folder: Path) -> Path:
    # A night's run of the report on the sales example, as a scheduled one runs
    datasets = fixture_datasets(folder=folder)
    copied(folder=datasets, assets=(REPORT,))
    return _night(
        folder=folder,
        sold={key: path.read_bytes() for key, path in FIXTURES.items()},
        at=START,
    )


def _later(*, folder: Path) -> Path:
    # The night after, each year's sales one fewer, so the report built then
    # differs from the one _space built
    return _night(
        folder=folder,
        sold={key: fewer_rows(path=path) for key, path in FIXTURES.items()},
        at=LATER,
    )


def _night(*, folder: Path, sold: Mapping[Key, bytes], at: datetime) -> Path:
    return dashboard_space(
        folder=folder,
        datasets=folder / "datasets",
        replies=sold_replies(sold=sold),
        at=at,
    )


def _ran(
    *, space: Path, at: RunId | None, monkeypatch: pytest.MonkeyPatch
) -> pl.DataFrame:
    # The report's notebook as a person runs it, pinned to at
    read_from(space=space, monkeypatch=monkeypatch)
    _, defined = price_paid_by_year.app.run(defs={"at": at})
    return defined["by_year"]


def _published(*, ledger: Exported, run: RunId) -> dict[tuple[str, str], str]:
    return {
        (entry.asset, entry.key): entry.content_hash
        for entry in ledger.snapshot_entries
        if entry.run == run
    }


def test_the_build_is_the_notebook_in_the_declared_types() -> None:
    built = price_paid.by_year(price_paid=SOME_SALES).collect()

    assert built.schema == pl.Schema(
        {"year": pl.Int64, "sales": pl.Int64, "median_price": pl.Float64}
    )
    assert built.rows() == [(2023, 2, 200_000.0), (2024, 3, 400_000.0)]


def test_a_report_records_the_run_it_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = _space(folder=tmp_path)
    ledger = exported(root=space)

    reported = [each for each in ledger.versions if each.asset == REPORT]

    assert sorted(each.key for each in reported) == sorted(FIXTURES)
    [run] = {each.run for each in reported}
    published = _published(ledger=ledger, run=run)
    # What each key's data id says it read is what the run that built it
    # published, so the ledger names the snapshot the notebook read
    for version in reported:
        read_by = {
            (each.input_asset, each.input_key): each.input_content_hash
            for each in ledger.inputs
            if each.data_id == version.data_id
        }
        assert read_by == {(SALES, version.key): published[SALES, version.key]}
        assert published[REPORT, version.key] == version.content_hash
    # And the notebook pinned to that run reads it again, to the same table,
    # though a later run has changed the sales and so the report
    _later(folder=tmp_path)
    read_from(space=space, monkeypatch=monkeypatch)
    stored = read(asset=REPORT, at=run).collect().sort("year")
    assert not read(asset=REPORT).collect().sort("year").equals(stored)
    again = _ran(space=space, at=run, monkeypatch=monkeypatch)
    assert again.cast(stored.collect_schema()).equals(stored)


def test_the_report_notebook_unpinned_reads_what_readers_see(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = _space(folder=tmp_path)

    by_year = _ran(space=space, at=None, monkeypatch=monkeypatch)

    assert by_year["sales"].sum() == sum(
        len(path.read_text(encoding="utf-8").splitlines()) for path in FIXTURES.values()
    )


def test_the_report_notebook_says_first_which_run_it_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = _space(folder=tmp_path)
    [run] = {each.run for each in exported(root=space).versions}
    # Each output in the order the notebook shows it, as its cells show them
    # by a call, not as the outputs a run returns
    shown: list[mo.Html] = []
    monkeypatch.setattr(mo.output, "replace", shown.append)

    _ran(space=space, at=run, monkeypatch=monkeypatch)

    assert shown[0].text == mo.md(pin_note(at=run)).text


def test_git_ignores_the_outputs_marimo_keeps_beside_the_report() -> None:
    # Exporting the report writes every cell's output there, which the code
    # hash leaves out, as it is not code
    kept = CHECKOUT / "src/fryer/report/__marimo__/session/price_paid_by_year.py.json"
    # check-ignore fails, so git raises, for a path git would not ignore
    git(
        folder=CHECKOUT,
        arguments=("check-ignore", "--quiet", str(kept.relative_to(CHECKOUT))),
    )
