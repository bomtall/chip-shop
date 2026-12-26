import os
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING

import httpx

from fryer.cli.checkout import (
    CHECKOUT,
    DATASETS,
    SOURCE,
    WAIVERS,
    CheckoutGoldens,
    checkout_code,
)
from fryer.core.clock import SystemClock
from fryer.core.settings import current_user
from fryer.fetch.wait import system_sleep

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

    from fryer.core.clock import Clock
    from fryer.fetch.wait import Sleep
    from fryer.run.code import Code
    from fryer.run.declared import Goldens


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
    # Worked out only by a command that plans, as it runs uv and git
    code: Callable[[], Code]
    # Read only by a run, the one command that promotes
    goldens: Goldens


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
    )
