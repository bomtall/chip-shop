import os
import subprocess
import sys
from pathlib import Path

from fryer.core.frozen import FrozenModel
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.objects import DATA

# The build-twice check at the store level: the same table built in two fresh
# processes, from rows in different orders, under different thread counts,
# hash seeds and time zones, must be one content hash and one object. Later
# phases run the same check on real builds
REPO = Path(__file__).parents[2]
# Long enough for a slow machine, short enough that a hung child fails the
# test instead of holding up the gate
TIMEOUT_SECONDS = 120


class _Build(FrozenModel):
    # What one build varies: the row order, then the process it runs in
    seed: int
    threads: int
    hash_seed: int
    time_zone: str

    def environment(self) -> dict[str, str]:
        return {
            **os.environ,
            "POLARS_MAX_THREADS": str(self.threads),
            "PYTHONHASHSEED": str(self.hash_seed),
            "TZ": self.time_zone,
        }


FIRST = _Build(seed=1, threads=1, hash_seed=1, time_zone="UTC")
SECOND = _Build(seed=2, threads=4, hash_seed=2, time_zone="Pacific/Auckland")


def _build(*, location: Path, build: _Build) -> str:
    done = subprocess.run(  # noqa: S603 - this Python, running a fixed module
        [
            sys.executable,
            "-m",
            "tests.store.build_once",
            str(location),
            str(build.seed),
        ],
        cwd=REPO,
        env=build.environment(),
        capture_output=True,
        check=True,
        text=True,
        timeout=TIMEOUT_SECONDS,
    )
    return done.stdout


def _objects(*, location: Path) -> list[str]:
    return sorted(path.name for path in (location / ACCESS_CLASS / "objects").iterdir())


def test_two_builds_in_separate_stores_give_one_hash_and_the_same_bytes(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "first", tmp_path / "second"

    one = _build(location=first, build=FIRST)
    other = _build(location=second, build=SECOND)

    assert one == other
    assert _objects(location=first) == _objects(location=second) == [one]
    written = [
        location / ACCESS_CLASS / "objects" / one / DATA for location in (first, second)
    ]
    assert written[0].read_bytes() == written[1].read_bytes()


def test_two_builds_in_one_store_are_one_object(tmp_path: Path) -> None:
    one = _build(location=tmp_path, build=FIRST)
    other = _build(location=tmp_path, build=SECOND)

    assert one == other
    assert _objects(location=tmp_path) == [one]
