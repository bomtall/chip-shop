import os
import socket
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING

import httpx

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import GRAPH_PAGE
from fryer.cli.console import HOST, Console, start_console
from fryer.store.ledger import Ledger
from fryer.store.lookup import ACCESS_CLASS
from tests.store.sample_export import SECOND, sample_rows

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

# A server starts in a few seconds; a page that takes far longer is broken
TRIES, PAUSE = 300, 0.1


def sample_space(*, folder: Path) -> Path:
    # The sample export, as the second of its runs exported it; the tree a
    # console page is given
    rows = sample_rows()
    ledger = Ledger(folder=folder / "ledger")
    ledger.record(rows=[row for table in rows.values() for row in table])
    root = folder / "space" / ACCESS_CLASS
    ledger.export(root=root, run=SECOND)
    return root


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return probe.getsockname()[1]


def sample_console(*, folder: Path) -> Console:
    # marimo writes its config, logs and state where the XDG folders say,
    # so a test keeps them in its own folder
    return Console(
        page=CONSOLE / GRAPH_PAGE,
        root=sample_space(folder=folder),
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
