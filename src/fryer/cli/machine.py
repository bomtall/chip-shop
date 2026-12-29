import os
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING

import httpx

from fryer.cli.checkout import (
    CHECKOUT,
    CONSOLE,
    DATASETS,
    SOURCE,
    WAIVERS,
    CheckoutCommits,
    CheckoutGoldens,
    checkout_code,
)
from fryer.cli.console import serve_console
from fryer.core.clock import SystemClock
from fryer.core.settings import current_user
from fryer.fetch.wait import system_sleep
from fryer.run.headroom import disk_free

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

    from fryer.cli.checkout import Commits
    from fryer.cli.console import Serve
    from fryer.core.clock import Clock
    from fryer.fetch.wait import Sleep
    from fryer.run.code import Code
    from fryer.run.declared import Goldens
    from fryer.run.headroom import FreeSpace


@dataclass(frozen=True, kw_only=True)
class Machine:
    # Everything a command reaches outside fryer, so a test can give its own
    environ: Mapping[str, str]
    user: str
    clock: Clock
    sleep: Sleep
    # Opened only by a run, the one command that reaches the network
    transport: Callable[[], httpx.BaseTransport]
    datasets: Path
    # Read only by a run, the one command that releases a held key
    waivers: Path
    # Worked out only by a command that needs the code that runs, all but
    # status and ui, as it runs uv and git
    code: Callable[[], Code]
    # Read by a run, the one command that promotes, by a plan, as what they
    # declare says how much of an asset a change of logic rebuilds, and by a
    # plan against another commit, which says what promotion would do
    goldens: Goldens
    # Read only by a plan against another commit
    commits: Commits
    # The console's pages, served only by fryer ui, until it is stopped
    console: Path
    serve: Serve
    # Read only by a run, before it writes, so a test need not fill a disk
    free_space: FreeSpace


def production_machine() -> Machine:
    return Machine(
        environ=os.environ,
        user=current_user(),
        clock=SystemClock(),
        sleep=system_sleep,
        transport=httpx.HTTPTransport,
        datasets=DATASETS,
        waivers=WAIVERS,
        code=partial(checkout_code, source=SOURCE),
        goldens=CheckoutGoldens(checkout=CHECKOUT),
        commits=CheckoutCommits(checkout=CHECKOUT),
        console=CONSOLE,
        serve=serve_console,
        free_space=disk_free,
    )
