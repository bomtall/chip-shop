import argparse
import math
import sys
from datetime import timedelta
from enum import IntEnum
from typing import TYPE_CHECKING, TextIO

from pydantic import TypeAdapter, ValidationError

from fryer.cli.checkout import CheckoutError
from fryer.cli.commands import (
    CommandError,
    against_command,
    plan_command,
    retain_command,
    rollback_command,
    run_command,
    status_command,
    ui_command,
    verify_command,
)
from fryer.cli.machine import production_machine
from fryer.cli.tables import human
from fryer.core.code_hash import CodeHashError
from fryer.core.data_id import DataIdError
from fryer.core.declaration import AssetName
from fryer.core.golden import GoldenError
from fryer.core.graph import GraphError
from fryer.core.ids import RunId
from fryer.core.keys import KeysError
from fryer.core.period import KeyFormatError
from fryer.core.settings import SettingsError
from fryer.run.budget import Budget
from fryer.run.code import UnsupportedError
from fryer.run.headroom import HeadroomError
from fryer.run.key_filter import EVERY_KEY, KeyFilter, period_bound
from fryer.run.lock import LockError
from fryer.run.output import Command, RunOutput, VerifyOutput, output_json
from fryer.run.retention import RetentionError
from fryer.run.rollback import RollbackError
from fryer.run.runner import RunError
from fryer.run.status import StatusError
from fryer.run.verify import VerifyError
from fryer.store.ledger import LedgerError
from fryer.store.ledger_export import LedgerExportError, RunOutcome
from fryer.validate.waiver import WaiverError

# What an --asset must be, read as a declaration reads its name
ASSET_NAME = TypeAdapter(AssetName)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.cli.machine import Machine
    from fryer.run.output import Output

# A scheduled run's budget, unless the command line gives another: kept
# small, to be gentle on the server and the sources, so a dataset's first
# backfill spreads over a few nights. A new key has no estimate, so the key
# line alone holds it back. Nothing is paid for yet
DAILY = Budget(
    keys=20,
    bytes=5_000_000_000,
    duration=timedelta(hours=2),
    spend_gbp=0.0,
)
# A backfill's, for when someone wants keys done now: larger, but still an
# end, so a backfill run by hand in the day is done before the night's run,
# which the lock would refuse while it works
BACKFILL = Budget(
    keys=1_000,
    bytes=100_000_000_000,
    duration=timedelta(hours=8),
    spend_gbp=0.0,
)
# How long a snapshot is kept once readers of current stopped seeing it:
# far longer than any query runs, so none loses its files part way, and long
# enough to roll back to after a month's runs
KEPT_FOR = timedelta(days=30)
# What a person runs to change what a space keeps, other than by a run
TENDING = frozenset({Command.ROLLBACK, Command.RETAIN})
# The console's command, which serves until stopped, so prints no output
UI = "ui"
# marimo's own, so a console started either way is at the same address
PORT = 2718
MAX_PORT = 65535
MAX_MINUTES = timedelta.max // timedelta(minutes=1)
# What stops a command before it does what was asked, said in one line, not a
# traceback; anything else is a fault in fryer, and shows where
REFUSALS = (
    CheckoutError,
    CodeHashError,
    CommandError,
    DataIdError,
    GoldenError,
    GraphError,
    KeysError,
    LedgerError,
    LedgerExportError,
    LockError,
    RetentionError,
    RollbackError,
    RunError,
    SettingsError,
    StatusError,
    UnsupportedError,
    VerifyError,
    WaiverError,
)


class ExitStatus(IntEnum):
    # 1, Python's own, is a fault in fryer, with its traceback; 2, argparse's
    # own, a command line it cannot read. Neither is given here
    SUCCEEDED = 0
    REFUSED = 3
    # A run that ended with a key failed or held, of what stands once it is
    # done, so a key still waiting out its backoff counts; what it did is
    # printed too. Apart from 1, so a scheduler can tell a source's fault from
    # fryer's, and from each other, as a hold waits for a person
    FAILED = 4
    HELD = 5
    # fryer verify found a key rebuilt to other content than its run
    # recorded, or one it could not rebuild
    DIFFERED = 6
    # A run or backfill refused as its write location has too little disk
    # free, apart from 3, so a scheduler can tell a full disk, which a person
    # must clear, from a refusal the next commit may fix
    NO_HEADROOM = 7


# A run that returns has ended, so is never interrupted: one killed part way
# exits however it was killed
RUN_EXITS: Mapping[RunOutcome, ExitStatus] = {
    RunOutcome.SUCCEEDED: ExitStatus.SUCCEEDED,
    RunOutcome.FAILED: ExitStatus.FAILED,
    RunOutcome.HELD: ExitStatus.HELD,
}


def main(*, argv: Sequence[str], machine: Machine, out: TextIO, err: TextIO) -> int:
    asked = _parser().parse_args(argv)
    try:
        if asked.command == UI:
            return ui_command(machine=machine, port=asked.port)
        output = _done(command=Command(asked.command), asked=asked, machine=machine)
    except HeadroomError as error:
        return _refused(
            command=asked.command, error=error, err=err, status=ExitStatus.NO_HEADROOM
        )
    except REFUSALS as error:
        return _refused(
            command=asked.command, error=error, err=err, status=ExitStatus.REFUSED
        )
    out.write(output_json(output=output) if asked.json else human(output=output))
    # An honest exit, so a scheduler sees what a person would
    if isinstance(output, RunOutput):
        return RUN_EXITS[output.run.outcome]
    if isinstance(output, VerifyOutput) and not output.reproduced():
        return ExitStatus.DIFFERED
    return ExitStatus.SUCCEEDED


def _refused(
    *, command: str, error: Exception, err: TextIO, status: ExitStatus
) -> ExitStatus:
    err.write(f"fryer {command}: {error}\n")
    return status


def entry() -> None:
    # The fryer console script
    sys.exit(
        main(
            argv=sys.argv[1:],
            machine=production_machine(),
            out=sys.stdout,
            err=sys.stderr,
        )
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fryer",
        description="Fetch public datasets and build versioned tables from them.",
    )
    form = argparse.ArgumentParser(add_help=False)
    form.add_argument(
        "--json",
        action="store_true",
        help="print JSON, as its schema in schemas/ describes, not a table",
    )
    daily = _budget_options(default=DAILY)
    asked = _filter_options()
    commands = parser.add_subparsers(dest="command", required=True)
    planned = commands.add_parser(
        Command.PLAN,
        parents=[form, daily, asked],
        help="show what a run would do and why, or a backfill given its budget;"
        " changes nothing",
    )
    planned.add_argument(
        "--against",
        metavar="REF",
        help="a commit, such as main: say instead which assets production would"
        " rebuild, alias, promote or hold once this checkout replaces it, from"
        " code alone, reading no space; takes no --asset, --from or --to",
    )
    commands.add_parser(
        Command.RUN, parents=[form, daily], help="do the plan within the budget"
    )
    commands.add_parser(
        Command.STATUS, parents=[form], help="the last run, held keys, freshness"
    )
    commands.add_parser(
        Command.BACKFILL,
        parents=[form, _budget_options(default=BACKFILL), asked],
        help="do the plan for the keys asked for, and what they wait for, now",
    )
    verified = commands.add_parser(
        Command.VERIFY,
        parents=[form],
        help="rebuild what a run built, from the inputs it recorded, with the"
        " code now, and compare content hashes; publishes nothing",
    )
    verified.add_argument("run", type=RunId, help="the run's id, as status shows it")
    rolled = commands.add_parser(
        Command.ROLLBACK,
        parents=[form],
        help="return readers to the snapshot an earlier run published, and"
        " reject what that withdraws, so no run publishes it again until a fix",
    )
    rolled.add_argument(
        "to", metavar="RUN", type=RunId, help="the run whose snapshot to return to"
    )
    retained = commands.add_parser(
        Command.RETAIN,
        parents=[form],
        help=f"remove the snapshots readers stopped seeing over {KEPT_FOR.days}"
        " days ago, and the built objects no snapshot kept points at; raw is"
        " kept for ever",
    )
    retained.add_argument(
        "--dry-run",
        action="store_true",
        help="list what would be removed, and remove nothing",
    )
    retained.add_argument(
        "--pin",
        metavar="RUN",
        action="append",
        dest="pinned",
        type=RunId,
        help="a run whose snapshot to keep however old, as a report that read"
        " it needs; given again for more",
    )
    ui = commands.add_parser(
        UI, help="serve the console on this machine alone, until stopped"
    )
    ui.add_argument(
        "--port",
        type=_port,
        default=PORT,
        help="the port to serve on (default %(default)s)",
    )
    return parser


def _budget_options(*, default: Budget) -> argparse.ArgumentParser:
    budget = argparse.ArgumentParser(add_help=False)
    budget.add_argument(
        "--max-keys",
        type=_whole,
        default=default.keys,
        help="the most keys to work on (default %(default)s)",
    )
    budget.add_argument(
        "--max-bytes",
        type=_whole,
        default=default.bytes,
        help="the most bytes to write, as estimated (default %(default)s)",
    )
    budget.add_argument(
        "--max-minutes",
        type=_minutes,
        default=int(default.duration / timedelta(minutes=1)),
        help="the longest to take, as estimated (default %(default)s)",
    )
    budget.add_argument(
        "--max-spend-gbp",
        type=_pounds,
        default=default.spend_gbp,
        help="the most to pay outside services, in pounds (default %(default)s)",
    )
    return budget


def _filter_options() -> argparse.ArgumentParser:
    asked = argparse.ArgumentParser(add_help=False)
    asked.add_argument(
        "--asset",
        action="append",
        dest="assets",
        type=_asset,
        help="an asset to work on, raw or table, given again for more"
        " (default every asset)",
    )
    asked.add_argument(
        "--from",
        dest="first",
        type=_key,
        help="the first period to work on, such as 2020, 2020-Q2 or 2020-06;"
        " a key with any day in it or later counts, and a key that names no"
        " period does not (default the oldest)",
    )
    asked.add_argument(
        "--to",
        dest="last",
        type=_key,
        help="the last period to work on; a key with any day in it or earlier"
        " counts, so 2022 takes 2022-12 (default the newest)",
    )
    return asked


def _done(*, command: Command, asked: argparse.Namespace, machine: Machine) -> Output:
    if command == Command.PLAN:
        return _plan(asked=asked, machine=machine)
    if command == Command.RUN:
        return run_command(
            machine=machine, budget=_budget(asked=asked), asked=EVERY_KEY
        )
    if command == Command.BACKFILL:
        return run_command(
            machine=machine, budget=_budget(asked=asked), asked=_filter(asked=asked)
        )
    if command == Command.VERIFY:
        return verify_command(machine=machine, run=asked.run)
    if command in TENDING:
        return _tended(command=command, asked=asked, machine=machine)
    return status_command(machine=machine)


def _tended(*, command: Command, asked: argparse.Namespace, machine: Machine) -> Output:
    if command == Command.ROLLBACK:
        return rollback_command(machine=machine, to=asked.to)
    return retain_command(
        machine=machine,
        kept_for=KEPT_FOR,
        pinned=frozenset(asked.pinned or ()),
        dry_run=asked.dry_run,
    )


def _plan(*, asked: argparse.Namespace, machine: Machine) -> Output:
    if asked.against is not None:
        return _against(asked=asked, machine=machine)
    return plan_command(
        machine=machine, budget=_budget(asked=asked), asked=_filter(asked=asked)
    )


def _against(*, asked: argparse.Namespace, machine: Machine) -> Output:
    # Every asset, as a merge changes them all at once; a budget cuts keys,
    # which this does not list, so it is left as given
    if _filter(asked=asked) != EVERY_KEY:
        msg = "--against reports every asset, so it takes no --asset, --from or --to"
        raise CommandError(msg)
    return against_command(machine=machine, ref=asked.against)


def _budget(*, asked: argparse.Namespace) -> Budget:
    return Budget(
        keys=asked.max_keys,
        bytes=asked.max_bytes,
        duration=timedelta(minutes=asked.max_minutes),
        spend_gbp=asked.max_spend_gbp,
    )


def _filter(*, asked: argparse.Namespace) -> KeyFilter:
    return KeyFilter(
        assets=None if asked.assets is None else frozenset(asked.assets),
        first=asked.first,
        last=asked.last,
    )


def _asset(text: str) -> str:
    try:
        return ASSET_NAME.validate_python(text)
    except ValidationError as error:
        msg = f"{text!r} is not an asset's name, such as raw.land_registry.price_paid"
        raise argparse.ArgumentTypeError(msg) from error


def _key(text: str) -> str:
    try:
        return period_bound(text=text)
    except KeyFormatError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def _whole(text: str) -> int:
    # Called by argparse, which passes the text alone
    try:
        value = int(text)
    except ValueError as error:
        msg = f"{text!r} is not a whole number"
        raise argparse.ArgumentTypeError(msg) from error
    if value < 0:
        msg = f"{text} is below zero"
        raise argparse.ArgumentTypeError(msg)
    return value


def _minutes(text: str) -> int:
    # More than a timedelta holds is refused as argparse refuses any other
    # value, not left to fail later as a fault in fryer
    value = _whole(text)
    if value > MAX_MINUTES:
        msg = f"{text} is more minutes than a budget can hold, {MAX_MINUTES:,}"
        raise argparse.ArgumentTypeError(msg)
    return value


def _port(text: str) -> int:
    value = _whole(text)
    if not 0 < value <= MAX_PORT:
        msg = f"{text} is not a port, from 1 to {MAX_PORT}"
        raise argparse.ArgumentTypeError(msg)
    return value


def _pounds(text: str) -> float:
    try:
        value = float(text)
    except ValueError as error:
        msg = f"{text!r} is not a number"
        raise argparse.ArgumentTypeError(msg) from error
    if not math.isfinite(value) or value < 0:
        msg = f"{text} is not a sum of pounds from zero up"
        raise argparse.ArgumentTypeError(msg)
    return value
