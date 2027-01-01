import html
import importlib.util
import json
import os
import socket
import sys
import time
from contextlib import contextmanager
from enum import StrEnum
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx

from fryer.cli.checkout import CONSOLE
from fryer.cli.console import HOST, Console, start_console
from fryer.store.ledger import Ledger
from fryer.store.lookup import ACCESS_CLASS
from tests.store.sample_export import SECOND, sample_rows

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping, Sequence
    from pathlib import Path

    import marimo as mo
    import pytest

    from fryer.core.ids import RunId
    from fryer.store.ledger_export import Row

# A server starts in a few seconds; a page that takes far longer is broken
TRIES, PAUSE = 300, 0.1
# What marimo writes each chart's Vega-Lite spec into, as a JSON string of it
SPEC = "data-data='"


class Page(StrEnum):
    # The console's pages, each a marimo app in its folder, which fryer ui
    # serves whole, so only the tests name them
    GRAPH = "graph.py"
    VALIDATION = "validation.py"
    PLAN = "plan.py"
    ASSET = "asset.py"
    RUNS = "runs.py"
    SOURCES = "sources.py"
    PROMOTION = "promotion.py"
    VERSION = "version.py"
    LOOKUP = "lookup.py"
    EXPLORE = "explore.py"
    # The subject dashboards, in a folder of their own within the console's
    HOUSE_PRICES = "dashboards/house_prices.py"
    CRIME = "dashboards/crime.py"
    COLLISIONS = "dashboards/collisions.py"
    SCHOOLS = "dashboards/schools.py"
    UK_ECONOMY = "dashboards/uk_economy.py"
    WORLD = "dashboards/world.py"
    MONEY = "dashboards/money.py"


def sample_space(*, folder: Path) -> Path:
    # The sample export, as the second of its runs exported it; the tree a
    # console page is given
    rows = sample_rows()
    return exported_space(
        folder=folder,
        rows=[row for table in rows.values() for row in table],
        run=SECOND,
    )


def exported_space(*, folder: Path, rows: Sequence[Row], run: RunId) -> Path:
    # A ledger holding rows, exported as run exports it
    ledger = Ledger(folder=folder / "ledger")
    ledger.record(rows=rows)
    root = folder / "space" / ACCESS_CLASS
    ledger.export(root=root, run=run)
    return root


def read(*, drawn: mo.Html) -> str:
    # As a person reads it, each character reference read back
    return html.unescape(drawn.text)


def chart_specs(*, drawn: mo.Html) -> dict[str, dict[str, Any]]:
    # Each chart's spec by its title, read from the page as marimo writes it,
    # each quote within the attribute escaped
    chunks = drawn.text.split(SPEC)[1:]
    specs = [
        json.loads(json.loads(html.unescape(chunk.partition("'")[0])))
        for chunk in chunks
    ]
    return {spec["title"]["text"]: spec for spec in specs}


def page_text(*, page: Page, root: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    # The page's app as marimo runs it, with the arguments fryer ui gives it;
    # what it shows is its last cell's output, as a person reads it
    monkeypatch.setattr(sys, "argv", [page, "--root", str(root)])
    outputs, _ = run_app(folder=CONSOLE, app=page, defs={})
    return read(drawn=outputs[-1])


def run_app(
    *, folder: Path, app: str, defs: Mapping[str, Any]
) -> tuple[Sequence[Any], Mapping[str, Any]]:
    # A marimo app in folder run as a script runs it, headless, with defs in
    # place of what the cells that define them would: each cell's output, and
    # what its cells define, by name
    spec = importlib.util.spec_from_file_location(
        app.removesuffix(".py").replace("/", "."), folder / app
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.app.run(defs=dict(defs))


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return probe.getsockname()[1]


def sample_console(*, folder: Path) -> Console:
    return console_of(folder=folder, root=sample_space(folder=folder))


def console_of(*, folder: Path, root: Path) -> Console:
    # Every page, as fryer ui serves them, over root
    return pages_console(folder=folder, pages=CONSOLE, root=root)


def pages_console(*, folder: Path, pages: Path, root: Path) -> Console:
    # The pages of a folder, served as fryer ui serves the console's. marimo
    # writes its config, logs and state where the XDG folders say, so a test
    # keeps them in its own folder
    return Console(
        pages=pages,
        root=root,
        port=free_port(),
        environ={
            **os.environ,
            "XDG_CONFIG_HOME": str(folder / "config"),
            "XDG_CACHE_HOME": str(folder / "cache"),
            "XDG_STATE_HOME": str(folder / "state"),
        },
    )


def address(*, console: Console) -> str:
    return f"http://{HOST}:{console.port}/"


def page_address(*, served: str, page: str) -> str:
    # As marimo's home page links each page of the folder it serves, the
    # slash before a page in a folder within it escaped
    return f"{served}?file={quote(page, safe='')}"


def wait_until_served(*, console: Console) -> None:
    for _ in range(TRIES):
        try:
            if httpx.get(address(console=console)).status_code == httpx.codes.OK:
                return
        except httpx.ConnectError:
            pass
        time.sleep(PAUSE)
    msg = f"nothing was served at {address(console=console)}"
    raise AssertionError(msg)


@contextmanager
def serving(*, console: Console) -> Generator[str]:
    # Stopped however the test ends, so no server outlives it
    process = start_console(console=console)
    try:
        wait_until_served(console=console)
        yield address(console=console)
    finally:
        process.terminate()
        process.wait()
