import signal
import subprocess
import sys
from pathlib import Path
from typing import Protocol

from fryer.core.frozen import FrozenModel
from fryer.ui.root import ROOT

# The console listens on the machine alone; the tailnet reaches it through
# Tailscale's proxy, which says who is asking
HOST = "127.0.0.1"


class Console(FrozenModel):
    # The folder of marimo apps, one per page, served together, so marimo's
    # home page lists every page in it and a new page is a new file alone
    pages: Path
    # The access class's tree the page reads the ledger export of
    root: Path
    port: int
    # What marimo runs in; it keeps its config, logs and state in the XDG
    # folders this names, or under the home folder
    environ: dict[str, str]


class Serve(Protocol):
    # The one way fryer ui serves, so a test can see what it would serve
    # without starting a server

    def __call__(self, *, console: Console) -> int: ...


def start_console(*, console: Console) -> subprocess.Popen[bytes]:
    # marimo's own server, run from the interpreter fryer runs in, so the
    # pages import the same fryer. It runs them read-only, without their code
    return subprocess.Popen(  # noqa: S603 - a fixed command; its paths are fryer's own
        [
            sys.executable,
            "-m",
            "marimo",
            "run",
            str(console.pages),
            "--headless",
            "--host",
            HOST,
            "--port",
            str(console.port),
            "--",
            f"--{ROOT}",
            str(console.root),
        ],
        env=console.environ,
    )


def serve_console(*, console: Console) -> int:
    # Until it is stopped, returning marimo's exit status, as one that could
    # not start says why on its own
    process = start_console(console=console)
    # A library can take SIGINT for itself behind Python's back, as polars
    # does once it has scanned a file, so Python's own handler is put back
    # for Ctrl-C to stop the wait
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        return process.wait()
    except KeyboardInterrupt:
        # Ctrl-C at a terminal reaches marimo as well, but one sent to fryer
        # alone would leave it running. Stopped as asked, so not a failure
        process.terminate()
        process.wait()
        return 0
    finally:
        signal.signal(signal.SIGINT, previous)
