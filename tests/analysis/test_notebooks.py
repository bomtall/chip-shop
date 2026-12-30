from enum import StrEnum
from typing import TYPE_CHECKING, Any

import marimo as mo
import polars as pl
import pytest

import fryer.read
from fryer.analysis.pin import pin_note
from fryer.cli.checkout import CHECKOUT
from fryer.core.ids import RunId
from fryer.read import read
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui.snapshot import newest_snapshot
from tests.analysis.reading import read_from
from tests.cli.repo import git
from tests.ui.collisions_space import HAPPENED, collisions_later, collisions_space
from tests.ui.house_prices_space import SOLD, house_prices_later, house_prices_space
from tests.ui.space import run_app

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.declaration import AssetName

NOTEBOOKS = CHECKOUT / "notebooks"


class Notebook(StrEnum):
    PRICE_PAID = "price_paid.py"
    COLLISIONS = "collisions.py"


class Pin(StrEnum):
    # What a notebook's at may name
    NO_RUN = "no run"
    PUBLISHED_RUN = "published run"


# The space each notebook reads, and the first table it shows
SPACES = {
    Notebook.PRICE_PAID: house_prices_space,
    Notebook.COLLISIONS: collisions_space,
}
# A run the night after, which changes what each notebook's space holds
LATER_RUNS = {
    Notebook.PRICE_PAID: house_prices_later,
    Notebook.COLLISIONS: collisions_later,
}
FIRST_TABLES = {Notebook.PRICE_PAID: "by_year", Notebook.COLLISIONS: "unlocated"}


def _ran(
    *,
    notebook: Notebook,
    space: Path,
    at: RunId | None,
    monkeypatch: pytest.MonkeyPatch,
) -> Mapping[str, Any]:
    # Run headless, as a script, pinned to at, reading the space through the
    # settings alone: what its cells define
    read_from(space=space, monkeypatch=monkeypatch)
    _, defined = run_app(folder=NOTEBOOKS, app=notebook, defs={"at": at})
    return defined


def _published_run(*, space: Path) -> RunId:
    # The newest run that published the space
    snapshot = newest_snapshot(exported=exported(root=space))
    assert snapshot is not None
    return snapshot.run.run


def _rows(*, path: Path, header: bool) -> int:
    lines = path.read_text(encoding="utf-8").splitlines()
    return len(lines) - header


def test_the_tests_run_every_notebook_in_the_folder() -> None:
    notebooks = {
        each.name for each in NOTEBOOKS.glob("*.py") if each.name != "__init__.py"
    }

    assert notebooks == set(Notebook)


def test_git_ignores_the_outputs_marimo_keeps_beside_a_notebook() -> None:
    # Exporting or editing a notebook writes every cell's output there, and a
    # notebook run on production would put rows of real data in a public repo
    for notebook in Notebook:
        kept = NOTEBOOKS / "__marimo__" / "session" / f"{notebook}.json"
        # check-ignore fails, so git raises, for a path git would not ignore
        git(
            folder=CHECKOUT,
            arguments=("check-ignore", "--quiet", str(kept.relative_to(CHECKOUT))),
        )


def test_the_price_paid_notebook_runs_on_the_examples(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = house_prices_space(folder=tmp_path)

    defined = _ran(
        notebook=Notebook.PRICE_PAID, space=space, at=None, monkeypatch=monkeypatch
    )

    by_year = defined["by_year"]
    assert dict(zip(by_year["year"], by_year["sales"], strict=True)) == {
        int(key): _rows(path=path, header=False) for key, path in SOLD.items()
    }
    assert defined["by_grouping"]["sales"].sum() == by_year["sales"].sum()
    # Every postcode the examples' sales give is in the directory example
    assert defined["unlisted"]["unlisted"].to_list() == [0] * len(SOLD)
    assert defined["unlisted_codes"].is_empty()
    assert not defined["quantiles"].is_empty()


def test_the_collisions_notebook_runs_on_the_examples(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = collisions_space(folder=tmp_path)

    defined = _ran(
        notebook=Notebook.COLLISIONS, space=space, at=None, monkeypatch=monkeypatch
    )

    by_year = defined["unlocated"].group_by("year").agg(pl.col("collisions").sum())
    assert dict(zip(by_year["year"], by_year["collisions"], strict=True)) == {
        int(key): _rows(path=path, header=True) for key, path in HAPPENED.items()
    }
    assert (
        defined["districts"]["collisions"].sum()
        <= defined["unlocated"]["collisions"].sum()
    )


@pytest.mark.parametrize("notebook", Notebook)
def test_a_notebook_pinned_to_a_run_reads_its_snapshot_after_a_later_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, notebook: Notebook
) -> None:
    space = SPACES[notebook](folder=tmp_path)
    run = _published_run(space=space)
    shown = FIRST_TABLES[notebook]
    before = _ran(notebook=notebook, space=space, at=None, monkeypatch=monkeypatch)
    LATER_RUNS[notebook](folder=tmp_path)

    pinned = _ran(notebook=notebook, space=space, at=run, monkeypatch=monkeypatch)

    assert pinned[shown].equals(before[shown])
    # The later run changed what readers see, so the pin is what kept it
    now = _ran(notebook=notebook, space=space, at=None, monkeypatch=monkeypatch)
    assert not now[shown].equals(before[shown])


@pytest.mark.parametrize("notebook", Notebook)
def test_every_read_a_pinned_notebook_makes_is_pinned_to_its_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, notebook: Notebook
) -> None:
    # A later run that changed one asset alone would not show a read of
    # another that ignored the pin, so each read is checked
    space = SPACES[notebook](folder=tmp_path)
    run = _published_run(space=space)
    asked: list[RunId] = []

    def recorded(*, asset: AssetName, at: RunId) -> pl.LazyFrame:
        asked.append(at)
        return read(asset=asset, at=at)

    monkeypatch.setattr(fryer.read, "read", recorded)
    _ran(notebook=notebook, space=space, at=run, monkeypatch=monkeypatch)

    assert asked
    assert set(asked) == {run}


@pytest.mark.parametrize("pin", Pin)
@pytest.mark.parametrize("notebook", Notebook)
def test_a_notebook_says_first_whether_it_is_pinned_and_to_which_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, notebook: Notebook, pin: Pin
) -> None:
    space = SPACES[notebook](folder=tmp_path)
    at = _published_run(space=space) if pin is Pin.PUBLISHED_RUN else None
    read_from(space=space, monkeypatch=monkeypatch)

    outputs, _ = run_app(folder=NOTEBOOKS, app=notebook, defs={"at": at})

    # As the notebook's first output, above any table
    assert outputs[0].text == mo.md(pin_note(at=at)).text


@pytest.mark.parametrize("notebook", Notebook)
def test_a_notebook_pinned_to_a_run_that_published_nothing_reads_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, notebook: Notebook
) -> None:
    space = SPACES[notebook](folder=tmp_path)

    with pytest.raises(StoreError) as raised:
        _ran(
            notebook=notebook,
            space=space,
            at=RunId("20260101T000000Z-0000"),
            monkeypatch=monkeypatch,
        )

    assert "published no snapshot" in str(raised.value)
