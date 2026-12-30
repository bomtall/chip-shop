import io
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.cli.checkout import CONSOLE
from fryer.cli.machine import Machine
from fryer.cli.main import main
from fryer.run.code import Code
from tests.cli.commits import NO_COMMITS
from tests.examples.golden import DATASETS, fixtures
from tests.fetch.local import CSV, Reply, Routes, mock_transport
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.cli.console import Console
    from tests.fetch.local import Sleeper

SALES = "land_registry.price_paid"
RAW = f"raw.{SALES}"
FIXTURES = fixtures(asset=SALES)
LAND_REGISTRY = "publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"
# The declaration lists every year since 1995; the fixture holds two, so its
# keys are given as static values, which change nothing a key's rows hold
RANGE = 'kind = "range"\nstep = "year"\nstart = "1995"\n'
CODE = Code(
    source=Path(__file__).parents[2] / "src",
    environment_hash="e" * 64,
    git_sha="0" * 40,
    git_dirty=False,
    image_digest=None,
)
# The repo's own, which release nothing the fixture builds
WAIVERS = Path(__file__).parents[2] / "waivers.toml"
# Not a real account; settings only check it against a guarded space
USER = "someone"


@dataclass(frozen=True, kw_only=True)
class Said:
    status: int
    out: str
    err: str


@dataclass(kw_only=True)
class Served:
    # What fryer ui would serve, without starting a server
    consoles: list[Console] = field(default_factory=list)

    def __call__(self, *, console: Console) -> int:
        self.consoles.append(console)
        return 0


def fixture_datasets(*, folder: Path) -> Path:
    text = (DATASETS / f"{SALES}.toml").read_text(encoding="utf-8")
    assert RANGE in text
    listed = ", ".join(f'"{key}"' for key in FIXTURES)
    datasets = folder / "datasets"
    datasets.mkdir()
    (datasets / f"{SALES}.toml").write_text(
        text.replace(RANGE, f'kind = "static"\nvalues = [{listed}]\n'),
        encoding="utf-8",
    )
    return datasets


def fixture_routes(*, files: Mapping[str, Reply]) -> Routes:
    return Routes(replies=fixture_replies(files=files))


def fixture_replies(*, files: Mapping[str, Reply]) -> dict[str, list[Reply]]:
    # Each file at the published url, which moves it to prod1, as the source does
    replies: dict[str, list[Reply]] = {}
    for key, reply in files.items():
        asked = f"http://prod.{LAND_REGISTRY}/pp-{key}.csv"
        moved = f"http://prod1.{LAND_REGISTRY}/pp-{key}.csv"
        replies[asked] = [Reply(status=301, headers={"location": moved})]
        replies[moved] = [reply]
    return replies


def served_fixture() -> Routes:
    return fixture_routes(
        files={
            key: Reply(
                status=200, headers={"content-type": CSV}, body=path.read_bytes()
            )
            for key, path in FIXTURES.items()
        }
    )


def revised_fixture() -> Routes:
    # The fixture with 2024 revised at the source, to another size, so a probe
    # finds it changed and the run after builds and publishes it
    files = {key: path.read_bytes() for key, path in FIXTURES.items()}
    revised = files["2024"].replace(b'"NEWBUILD CLOSE"', b'"NEWBUILD CLOSE EAST"')
    assert revised != files["2024"]
    return fixture_routes(
        files={
            key: Reply(status=200, headers={"content-type": CSV}, body=body)
            for key, body in {**files, "2024": revised}.items()
        }
    )


def fixture_machine(
    *, folder: Path, environ: Mapping[str, str], sleep: Sleeper, routes: Routes
) -> Machine:
    return Machine(
        environ=environ,
        user=USER,
        clock=sleep.clock,
        sleep=sleep,
        transport=lambda: mock_transport(routes=routes),
        datasets=fixture_datasets(folder=folder),
        waivers=WAIVERS,
        code=lambda: CODE,
        goldens=UNDECLARED,
        commits=NO_COMMITS,
        console=CONSOLE,
        serve=Served(),
        free_space=PLENTY,
    )


def in_space(*, folder: Path) -> dict[str, str]:
    return {
        "FRYER_ENV": "dev",
        "FRYER_PATH_WRITE": str(folder / "space"),
        "FRYER_MIN_FREE_BYTES": str(HEADROOM),
    }


def said(*, argv: Sequence[str], machine: Machine) -> Said:
    out, err = io.StringIO(), io.StringIO()
    status = main(argv=argv, machine=machine, out=out, err=err)
    return Said(status=status, out=out.getvalue(), err=err.getvalue())
