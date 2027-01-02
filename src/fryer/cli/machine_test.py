import argparse
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import timedelta
from enum import IntEnum, StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, TextIO

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

# The image's whole build context; nothing else of the repo goes in, so the
# container is given no mount at all
HARNESS = Path(__file__).parents[3] / "machine-test"
IMAGE = "fryer-machine"
KVM = Path("/dev/kvm")
# Backstops for a hang past every wait the script in the image times itself
BUILD_TIMEOUT = timedelta(minutes=30)
RUN_TIMEOUT = timedelta(minutes=30)
REMOVE_TIMEOUT = timedelta(minutes=1)
# How much of the VM's serial console a failure prints, as tail -n reads it:
# its end, or with --keep-console all of it
CONSOLE_END = "60"
CONSOLE_ALL = "+1"
BUILD = "build"
TEST = "test"
# vm-test.sh's status when the container cannot open the KVM device; it gives
# every other failure 1
NO_KVM_IN_CONTAINER = 3


class ExitStatus(IntEnum):
    # 1 is Python's own, a fault here with its traceback, and 2 argparse's
    PASSED = 0
    NO_KVM = 3
    FAILED = 4
    TIMED_OUT = 5


class Output(StrEnum):
    SHOWN = "shown"
    CAPTURED = "captured"
    HIDDEN = "hidden"


@dataclass(frozen=True, kw_only=True)
class Ran:
    status: int
    # What the command printed, when its output was captured
    out: str


class Runner(Protocol):
    # Raises subprocess.TimeoutExpired once the command has been killed
    def __call__(
        self, *, args: Sequence[str], timeout: timedelta, output: Output
    ) -> Ran: ...


def run_command(*, args: Sequence[str], timeout: timedelta, output: Output) -> Ran:
    shown = output == Output.SHOWN
    done = subprocess.run(  # noqa: S603 - docker, with arguments built here alone
        args,
        timeout=timeout.total_seconds(),
        check=False,
        text=True,
        stdout=None if shown else _sink(output=output),
        stderr=None if shown else subprocess.DEVNULL,
    )
    return Ran(status=done.returncode, out=done.stdout or "")


def _sink(*, output: Output) -> int:
    return subprocess.PIPE if output == Output.CAPTURED else subprocess.DEVNULL


def build_args() -> list[str]:
    return [
        "docker",
        "build",
        "--tag",
        IMAGE,
        "--file",
        str(HARNESS / "Dockerfile"),
        str(HARNESS),
    ]


def run_args(*, name: str, console_lines: str) -> list[str]:
    # The VM's user-mode network NATs out through the container's, so the
    # container has none: on Docker's bridge the VM's root could reach the
    # host. SSH to the VM stays on the container's own loopback, which remains.
    # The container's root owns the KVM device it is given, so it needs none
    # of root's capabilities. --init passes Ctrl-C on to the script, which
    # stops the VM; --rm then removes the container and the disks in it
    return [
        "docker",
        "run",
        "--rm",
        "--init",
        "--name",
        name,
        "--network",
        "none",
        "--device",
        str(KVM),
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        IMAGE,
        console_lines,
    ]


def remove_args(*, name: str) -> list[str]:
    return ["docker", "rm", "--force", name]


def size_args() -> list[str]:
    return ["docker", "image", "inspect", "--format", "{{.Size}}", IMAGE]


def build(*, runner: Runner, out: TextIO, err: TextIO) -> ExitStatus:
    try:
        built = runner(args=build_args(), timeout=BUILD_TIMEOUT, output=Output.SHOWN)
    except subprocess.TimeoutExpired:
        return _said(
            err=err, text="the build took too long", status=ExitStatus.TIMED_OUT
        )
    if built.status != 0:
        return _said(
            err=err,
            text=f"docker build failed with status {built.status}",
            status=ExitStatus.FAILED,
        )
    size = _image_size(runner=runner)
    if size is not None:
        out.write(f"{IMAGE}: the image {IMAGE} is {size / 1e6:,.0f} MB\n")
        # Before the container's output, which reaches the terminal unbuffered
        out.flush()
    return ExitStatus.PASSED


def _image_size(*, runner: Runner) -> int | None:
    # The size is only reported, so a docker that cannot give it fails nothing
    try:
        sized = runner(args=size_args(), timeout=REMOVE_TIMEOUT, output=Output.CAPTURED)
    except subprocess.TimeoutExpired:
        return None
    if sized.status != 0 or not sized.out.strip().isdigit():
        return None
    return int(sized.out)


def test(
    *, runner: Runner, name: str, console_lines: str, out: TextIO, err: TextIO
) -> ExitStatus:
    built = build(runner=runner, out=out, err=err)
    if built != ExitStatus.PASSED:
        return built
    try:
        ran = runner(
            args=run_args(name=name, console_lines=console_lines),
            timeout=RUN_TIMEOUT,
            output=Output.SHOWN,
        )
    except subprocess.TimeoutExpired:
        return _said(
            err=err, text="the VM test took too long", status=ExitStatus.TIMED_OUT
        )
    finally:
        # Killing the docker client, as a timeout does, leaves the container
        # and the VM in it running, and --rm waits for them to stop
        _remove(runner=runner, name=name, err=err)
    if ran.status == NO_KVM_IN_CONTAINER:
        return _said(
            err=err,
            text=f"{KVM} is there but the container cannot open it; the VM needs"
            " KVM, so this machine cannot run it",
            status=ExitStatus.NO_KVM,
        )
    if ran.status != 0:
        return _said(
            err=err,
            text=f"the VM test failed with status {ran.status}",
            status=ExitStatus.FAILED,
        )
    return ExitStatus.PASSED


def _remove(*, runner: Runner, name: str, err: TextIO) -> None:
    # A remove that hangs is said, so the run's own outcome is still reported
    try:
        runner(
            args=remove_args(name=name), timeout=REMOVE_TIMEOUT, output=Output.HIDDEN
        )
    except subprocess.TimeoutExpired:
        err.write(
            f"{IMAGE}: the container {name} could not be removed in time;"
            f" docker rm --force {name} removes it\n"
        )


@dataclass(frozen=True, kw_only=True)
class Host:
    # Everything the command reaches outside itself, so a test can give its own
    runner: Runner
    clock: Callable[[], float]
    kvm: Path
    # The container's, so it can be removed by name however the run ends
    name: str


def main(*, argv: Sequence[str], host: Host, out: TextIO, err: TextIO) -> int:
    asked = _parser().parse_args(argv)
    started = host.clock()
    if asked.command == BUILD:
        status = build(runner=host.runner, out=out, err=err)
    elif not host.kvm.exists():
        status = _said(
            err=err,
            text=f"{host.kvm} is missing; the VM needs KVM, so this machine cannot"
            " run it",
            status=ExitStatus.NO_KVM,
        )
    else:
        status = test(
            runner=host.runner,
            name=host.name,
            console_lines=CONSOLE_ALL if asked.keep_console else CONSOLE_END,
            out=out,
            err=err,
        )
    seconds = round(host.clock() - started)
    out.write(f"{IMAGE} {asked.command}: {status.name.lower()} in {seconds} s\n")
    return status


def _said(*, err: TextIO, text: str, status: ExitStatus) -> ExitStatus:
    err.write(f"{IMAGE}: {text}\n")
    return status


def entry() -> None:
    # The fryer-machine console script; the container is named for this
    # process, so two runs at once never share one
    sys.exit(
        main(
            argv=sys.argv[1:],
            host=Host(
                runner=run_command,
                clock=time.monotonic,
                kvm=KVM,
                name=f"{IMAGE}-{os.getpid()}",
            ),
            out=sys.stdout,
            err=sys.stderr,
        )
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=IMAGE,
        description="Boot a throwaway Ubuntu VM in a one-off container and set it"
        " up with Ansible. Only Docker's image cache is left behind; docker image"
        f" rm {IMAGE} and docker builder prune remove it.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(BUILD, help=f"build the image {IMAGE}")
    tested = commands.add_parser(
        TEST,
        help="build the image if it changed, boot the VM, run the playbook twice,"
        " the second time to change nothing, and remove the container",
    )
    tested.add_argument(
        "--keep-console",
        action="store_true",
        help="on a failure, print the VM's whole serial console, not its end",
    )
    return parser
