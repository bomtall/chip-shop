import io
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from fryer.cli import machine_test
from fryer.cli.machine_test import (
    CONSOLE_ALL,
    CONSOLE_END,
    HARNESS,
    IMAGE,
    ExitStatus,
    Host,
    Output,
    Ran,
    build_args,
    entry,
    main,
    remove_args,
    run_args,
    run_command,
    size_args,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

NAME = "fryer-machine-1"
STARTED = 100.0
TOOK = 7.4
# A path that exists, standing in for a usable /dev/kvm
PRESENT = Path(__file__)
MISSING = Path("/no/such/kvm")


@dataclass(kw_only=True)
class FakeRunner:
    # What each command, by its word after docker, does instead of running: a
    # status, or an exception to raise
    done: dict[str, int | BaseException] = field(default_factory=dict)
    # What every command prints, as docker image inspect prints a size
    said: str = "961234567\n"
    calls: list[tuple[list[str], Output]] = field(default_factory=list)

    def __call__(
        self, *, args: Sequence[str], timeout: timedelta, output: Output
    ) -> Ran:
        assert timeout > timedelta(0)
        self.calls.append((list(args), output))
        outcome = self.done.get(args[1], 0)
        if isinstance(outcome, BaseException):
            raise outcome
        return Ran(status=outcome, out=self.said)

    def commands(self) -> list[str]:
        return [args[1] for args, _ in self.calls]


@dataclass(kw_only=True)
class Ended:
    status: int
    out: str
    err: str


def _main(*, argv: list[str], runner: FakeRunner, kvm: Path) -> Ended:
    out = io.StringIO()
    err = io.StringIO()
    times = iter((STARTED, STARTED + TOOK))
    host = Host(runner=runner, clock=lambda: next(times), kvm=kvm, name=NAME)
    status = main(argv=argv, host=host, out=out, err=err)
    return Ended(status=status, out=out.getvalue(), err=err.getvalue())


def test_the_image_is_built_from_the_harness_alone() -> None:
    assert build_args() == [
        "docker",
        "build",
        "--tag",
        IMAGE,
        "--file",
        str(HARNESS / "Dockerfile"),
        str(HARNESS),
    ]
    for name in ("Dockerfile", "vm-test.sh", "playbook.yml", "requirements.txt"):
        assert (HARNESS / name).is_file()


def test_the_container_is_given_kvm_and_no_network_mount_or_capability() -> None:
    # The whole command, so any flag added, such as a mount or host
    # namespace, fails it
    assert run_args(name=NAME, console_lines=CONSOLE_END) == [
        "docker",
        "run",
        "--rm",
        "--init",
        "--name",
        NAME,
        "--network",
        "none",
        "--device",
        "/dev/kvm",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        IMAGE,
        CONSOLE_END,
    ]


def test_a_passing_test_builds_runs_and_removes_the_container() -> None:
    runner = FakeRunner()

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.PASSED
    assert runner.calls == [
        (build_args(), Output.SHOWN),
        (size_args(), Output.CAPTURED),
        (run_args(name=NAME, console_lines=CONSOLE_END), Output.SHOWN),
        (remove_args(name=NAME), Output.HIDDEN),
    ]
    assert ended.out == (
        f"{IMAGE}: the image {IMAGE} is 961 MB\n{IMAGE} test: passed in 7 s\n"
    )
    assert ended.err == ""


def test_keep_console_asks_for_the_whole_console() -> None:
    runner = FakeRunner()

    _main(argv=["test", "--keep-console"], runner=runner, kvm=PRESENT)

    assert (
        run_args(name=NAME, console_lines=CONSOLE_ALL),
        Output.SHOWN,
    ) in runner.calls


def test_build_alone_neither_needs_kvm_nor_runs_a_container() -> None:
    runner = FakeRunner()

    ended = _main(argv=["build"], runner=runner, kvm=MISSING)

    assert ended.status == ExitStatus.PASSED
    assert runner.commands() == ["build", "image"]
    assert ended.out.endswith(f"{IMAGE} build: passed in 7 s\n")


@pytest.mark.parametrize(
    "unread",
    [
        pytest.param(1, id="refused"),
        pytest.param(subprocess.TimeoutExpired(cmd="docker", timeout=1), id="hung"),
    ],
)
def test_an_image_whose_size_cannot_be_read_still_passes(
    unread: int | BaseException,
) -> None:
    runner = FakeRunner(done={"image": unread})

    ended = _main(argv=["build"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.PASSED
    assert "MB" not in ended.out


def test_an_image_size_that_is_not_a_number_still_passes() -> None:
    runner = FakeRunner(said="no such image\n")

    ended = _main(argv=["build"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.PASSED
    assert "MB" not in ended.out


def test_without_kvm_nothing_is_run() -> None:
    runner = FakeRunner()

    ended = _main(argv=["test"], runner=runner, kvm=MISSING)

    assert ended.status == ExitStatus.NO_KVM
    assert runner.calls == []
    assert "/no/such/kvm is missing; the VM needs KVM" in ended.err
    assert ended.out == f"{IMAGE} test: no_kvm in 7 s\n"


def test_a_failed_build_runs_no_container() -> None:
    runner = FakeRunner(done={"build": 1})

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.FAILED
    assert runner.commands() == ["build"]
    assert "docker build failed with status 1" in ended.err


def test_a_build_that_hangs_is_reported_as_one() -> None:
    runner = FakeRunner(
        done={"build": subprocess.TimeoutExpired(cmd="docker", timeout=1)}
    )

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.TIMED_OUT
    assert runner.commands() == ["build"]
    assert "the build took too long" in ended.err


def test_a_failed_vm_test_still_removes_the_container() -> None:
    runner = FakeRunner(done={"run": 1})

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.FAILED
    assert runner.commands()[-2:] == ["run", "rm"]
    assert "the VM test failed with status 1" in ended.err


def test_a_vm_test_that_hangs_still_removes_the_container() -> None:
    runner = FakeRunner(
        done={"run": subprocess.TimeoutExpired(cmd="docker", timeout=1)}
    )

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.TIMED_OUT
    assert runner.commands()[-2:] == ["run", "rm"]
    assert "the VM test took too long" in ended.err


def test_kvm_the_container_cannot_open_is_a_refusal_not_a_failure() -> None:
    runner = FakeRunner(done={"run": 3})

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == ExitStatus.NO_KVM
    assert runner.commands()[-2:] == ["run", "rm"]
    assert "/dev/kvm is there but the container cannot open it" in ended.err
    assert ended.out.endswith(f"{IMAGE} test: no_kvm in 7 s\n")


@pytest.mark.parametrize(
    ("run", "status"),
    [
        pytest.param(0, ExitStatus.PASSED, id="passed"),
        pytest.param(1, ExitStatus.FAILED, id="failed"),
        pytest.param(
            subprocess.TimeoutExpired(cmd="docker", timeout=1),
            ExitStatus.TIMED_OUT,
            id="hung",
        ),
    ],
)
def test_a_remove_that_hangs_leaves_the_outcome_and_says_so(
    run: int | BaseException, status: ExitStatus
) -> None:
    runner = FakeRunner(
        done={"run": run, "rm": subprocess.TimeoutExpired(cmd="docker", timeout=1)}
    )

    ended = _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert ended.status == status
    assert f"docker rm --force {NAME} removes it" in ended.err
    assert ended.out.endswith(f"{IMAGE} test: {status.name.lower()} in 7 s\n")


def test_ctrl_c_still_removes_the_container() -> None:
    runner = FakeRunner(done={"run": KeyboardInterrupt()})

    with pytest.raises(KeyboardInterrupt):
        _main(argv=["test"], runner=runner, kvm=PRESENT)

    assert runner.commands()[-2:] == ["run", "rm"]


def test_the_runner_returns_the_status_and_any_output_captured(
    capfd: pytest.CaptureFixture[str],
) -> None:
    script = "import sys; print('said'); print('moaned', file=sys.stderr); sys.exit(3)"
    args = [sys.executable, "-c", script]
    minute = timedelta(minutes=1)

    assert run_command(args=args, timeout=minute, output=Output.SHOWN) == Ran(
        status=3, out=""
    )
    assert capfd.readouterr().out == "said\n"
    assert run_command(args=args, timeout=minute, output=Output.CAPTURED) == Ran(
        status=3, out="said\n"
    )
    assert run_command(args=args, timeout=minute, output=Output.HIDDEN) == Ran(
        status=3, out=""
    )
    assert capfd.readouterr() == ("", "")


def test_the_runner_kills_a_command_that_runs_too_long() -> None:
    args = [sys.executable, "-c", "import time; time.sleep(60)"]

    with pytest.raises(subprocess.TimeoutExpired):
        run_command(args=args, timeout=timedelta(seconds=0.1), output=Output.HIDDEN)


def test_the_console_script_reads_its_command_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Help alone, so no docker is reached
    monkeypatch.setattr(sys, "argv", [IMAGE, "--help"])

    with pytest.raises(SystemExit) as ended:
        entry()

    assert ended.value.code == 0
    assert f"docker image rm {IMAGE}" in capsys.readouterr().out
    assert Path("/dev/kvm") == machine_test.KVM
