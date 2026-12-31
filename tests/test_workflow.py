from pathlib import Path

from tests.cli.golden import AGAINST

WORKFLOW = Path(__file__).parents[1] / ".github" / "workflows" / "main.yml"
MACHINE = WORKFLOW.with_name("machine.yml")
REPORT = "${{ needs.plan-report.outputs.report }}"
# A full commit hash's length, as an action pinned by commit names it
COMMIT = 40


def _job(*, name: str) -> str:
    # A job's lines, up to the next job; jobs are the only keys indented twice
    lines = WORKFLOW.read_text(encoding="utf-8").splitlines(keepends=True)
    start = lines.index(f"  {name}:\n")
    end = next(
        (
            index
            for index in range(start + 1, len(lines))
            if lines[index].startswith("  ")
            and not lines[index].startswith("   ")
            and lines[index].rstrip().endswith(":")
        ),
        len(lines),
    )
    return "".join(lines[start:end])


def test_the_report_is_the_command_the_cli_golden_holds() -> None:
    report = _job(name="plan-report")

    assert f"uv run --no-dev fryer {' '.join(AGAINST)}\n" in report
    assert '>> "$GITHUB_STEP_SUMMARY"' in report
    # main is named for the commit the pull request merges into
    assert "fetch-depth: 2" in report
    assert "git branch main HEAD^1" in report


def test_the_report_is_written_outside_the_checkout_it_describes() -> None:
    report = _job(name="plan-report")

    # A file written into the checkout would make the merge commit read as dirty
    assert 'report="$RUNNER_TEMP/plan-report.md"' in report
    assert '} > "$report"\n' in report
    assert "plan-report.md" not in report.replace("$RUNNER_TEMP/plan-report.md", "")


def test_neither_job_blocks_a_merge_and_only_pull_requests_run_them() -> None:
    for name in ("plan-report", "plan-comment"):
        job = _job(name=name)

        assert "continue-on-error: true" in job
        assert "github.event_name == 'pull_request'" in job


def test_only_the_job_that_runs_no_pull_request_code_may_write() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    comment = _job(name="plan-comment")

    assert "\npermissions:\n  contents: read\n" in text
    assert text.count(": write") == comment.count(": write") == 1
    assert "pull-requests: write" in comment
    assert "uses:" not in comment


def test_a_fork_is_not_commented_on() -> None:
    comment = _job(name="plan-comment")

    assert "github.event.pull_request.head.repo.full_name == github.repository" in (
        comment
    )


def test_the_report_reaches_the_comment_through_the_environment_alone() -> None:
    comment = _job(name="plan-comment")

    assert comment.count(REPORT) == 1
    assert f"REPORT: {REPORT}\n" in comment
    assert "printf '%s\\n' \"$REPORT\"" in comment


def test_the_machine_job_runs_the_developers_command_on_kvm() -> None:
    machine = MACHINE.read_text(encoding="utf-8")

    assert machine.endswith("run: uv run --no-dev fryer-machine test\n")
    assert "/etc/udev/rules.d/99-kvm4all.rules" in machine
    assert "timeout-minutes:" in machine
    # Each path is watched by a push and a pull request alike
    push, pull_request = machine.split("\n  pull_request:\n")
    for path in (
        "machine-test/**",
        "src/fryer/cli/machine_test.py",
        "pyproject.toml",
        "uv.lock",
    ):
        watched = f'- "{path}"\n'
        assert watched in push
        assert watched in pull_request


def test_the_machine_job_uses_the_actions_main_pins() -> None:
    pinned = WORKFLOW.read_text(encoding="utf-8")
    uses = [
        line.strip().removeprefix("- ")
        for line in MACHINE.read_text(encoding="utf-8").splitlines()
        if "uses:" in line
    ]

    assert uses
    for line in uses:
        assert line in pinned
        assert len(line.split("@")[1].split(" #")[0]) == COMMIT
