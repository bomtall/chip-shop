import shutil
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pytest

from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.headroom import HeadroomError, disk_free, require_headroom
from fryer.run.key_filter import EVERY_KEY
from fryer.run.runner import LEDGER, run
from fryer.store.lookup import ACCESS_CLASS
from tests.fetch.local import Routes, mock_transport, sleeper
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY, FreeBytes
from tests.run.test_runner import (
    CODE,
    FIXTURES,
    ROOMY,
    _fixture_routes,
    _graph,
)

if TYPE_CHECKING:
    from pathlib import Path


@dataclass(kw_only=True)
class _Free:
    # As much free as given, and where it was asked, and whether what a killed
    # run left was still there when it was
    free: int
    leftover: Path
    asked: list[Path] = field(default_factory=list)
    unswept: list[bool] = field(default_factory=list)

    def __call__(self, *, path: Path) -> int:
        self.asked.append(path)
        self.unswept.append(self.leftover.exists())
        return self.free


def _run_with(*, tmp_path: Path, routes: Routes, free: _Free, minimum: int) -> None:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        run(
            settings=Settings(
                env=Env.DEV,
                path_write=tmp_path / "space",
                path_read=(),
                min_free_bytes=minimum,
            ),
            graph=_graph(tmp_path=tmp_path, keys=tuple(FIXTURES)),
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=free,
        )


def test_headroom_of_exactly_the_minimum_is_enough(tmp_path: Path) -> None:
    require_headroom(location=tmp_path, minimum=HEADROOM, free_space=PLENTY)
    require_headroom(
        location=tmp_path, minimum=HEADROOM, free_space=FreeBytes(free=HEADROOM)
    )


def test_headroom_below_the_minimum_is_refused(tmp_path: Path) -> None:
    with pytest.raises(HeadroomError) as raised:
        require_headroom(
            location=tmp_path,
            minimum=HEADROOM,
            free_space=FreeBytes(free=HEADROOM - 1),
        )

    assert f"only 999,999 bytes are free at {tmp_path}" in str(raised.value)
    assert "fewer than the 1,000,000 FRYER_MIN_FREE_BYTES asks" in str(raised.value)


def test_free_space_is_what_the_file_system_gives_a_writer(tmp_path: Path) -> None:
    # Read, never written: the one test of the real seam
    assert disk_free(path=tmp_path) == shutil.disk_usage(tmp_path).free


def test_a_run_without_headroom_fetches_and_records_nothing(tmp_path: Path) -> None:
    leftover = tmp_path / "space" / ACCESS_CLASS / "tmp" / "tmpkilled"
    leftover.parent.mkdir(parents=True)
    leftover.write_bytes(b"half")
    free = _Free(free=HEADROOM - 1, leftover=leftover)
    routes = _fixture_routes()

    with pytest.raises(HeadroomError):
        _run_with(tmp_path=tmp_path, routes=routes, free=free, minimum=HEADROOM)

    # Asked of the write location, once what a killed run left is swept
    assert free.asked == [tmp_path / "space"]
    assert free.unswept == [False]
    assert routes.seen == []
    assert not (tmp_path / "space" / LEDGER).exists()
