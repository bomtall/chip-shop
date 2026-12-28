import signal
import threading
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from fryer.cli.checkout import CONSOLE
from fryer.cli.console import Console, serve_console
from fryer.cli.main import PORT, ExitStatus
from fryer.store.lookup import ACCESS_CLASS
from tests.cli.fixture import Served, fixture_machine, in_space, said
from tests.fetch.local import Routes, sleeper
from tests.ui.space import Page, sample_console, wait_until_served

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.cli.machine import Machine


def _machine(*, tmp_path: Path, served: Served) -> Machine:
    machine = fixture_machine(
        folder=tmp_path,
        environ=in_space(folder=tmp_path),
        sleep=sleeper(),
        routes=Routes(replies={}),
    )
    return replace(machine, serve=served)


def test_the_console_serves_every_page_of_the_space_status_reads(
    tmp_path: Path,
) -> None:
    served = Served()

    done = said(argv=["ui"], machine=_machine(tmp_path=tmp_path, served=served))

    assert done.status == ExitStatus.SUCCEEDED
    assert done.out == ""
    assert served.consoles == [
        Console(
            pages=CONSOLE,
            root=tmp_path / "space" / ACCESS_CLASS,
            port=PORT,
            environ=in_space(folder=tmp_path),
        )
    ]


def test_the_tests_name_every_page_in_the_folder_served() -> None:
    # So the browser test of the home page looks for a link to each, the
    # dashboards' in their folder within it too, as marimo serves those
    pages = {
        each.relative_to(CONSOLE).as_posix()
        for each in CONSOLE.rglob("*.py")
        if each.name != "__init__.py"
    }

    assert pages == set(Page)


def test_the_console_takes_its_port_from_its_option(tmp_path: Path) -> None:
    served = Served()

    said(
        argv=["ui", "--port", "8080"],
        machine=_machine(tmp_path=tmp_path, served=served),
    )

    assert [each.port for each in served.consoles] == [8080]


@pytest.mark.parametrize("port", ["0", "65536", "web"])
def test_a_port_that_is_not_one_is_refused(
    tmp_path: Path, port: str, capsys: pytest.CaptureFixture[str]
) -> None:
    served = Served()

    with pytest.raises(SystemExit) as refused:
        said(
            argv=["ui", "--port", port],
            machine=_machine(tmp_path=tmp_path, served=served),
        )

    assert refused.value.code == 2  # noqa: PLR2004 - argparse's own status
    assert port in capsys.readouterr().err
    assert served.consoles == []


def test_the_console_serves_until_stopped_and_stops_with_fryer(
    tmp_path: Path,
) -> None:
    # A real marimo server, on a free port, stopped as Ctrl-C stops fryer ui
    console = sample_console(folder=tmp_path)
    main = threading.main_thread().ident
    assert main is not None

    def stop() -> None:
        wait_until_served(console=console)
        signal.pthread_kill(main, signal.SIGINT)

    stopper = threading.Thread(target=stop)
    stopper.start()

    status = serve_console(console=console)

    stopper.join()
    assert status == ExitStatus.SUCCEEDED
