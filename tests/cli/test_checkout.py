from pathlib import Path

import pytest

from fryer.cli.checkout import (
    CHECKOUT,
    DATASETS,
    SOURCE,
    WAIVERS,
    CheckoutError,
    checkout_code,
    git_state,
    outside_git,
)
from fryer.core.data_id import environment_hash, interpreter, locked_export
from tests.cli.repo import committed, git

REPO = Path(__file__).parents[2]


def test_fryer_runs_from_the_checkout_it_is_in() -> None:
    assert SOURCE == REPO / "src"
    assert CHECKOUT == REPO
    assert DATASETS == REPO / "datasets"
    assert WAIVERS == REPO / "waivers.toml"


def test_a_committed_tree_is_clean(tmp_path: Path) -> None:
    sha = committed(folder=tmp_path / "repo")

    state = git_state(checkout=tmp_path / "repo")

    assert state.sha == sha
    assert len(state.sha) == 40  # noqa: PLR2004 - a SHA-1 in hex
    assert not state.dirty


def test_a_changed_file_makes_the_tree_dirty(tmp_path: Path) -> None:
    committed(folder=tmp_path / "repo")
    (tmp_path / "repo" / "kept.txt").write_text("changed\n", encoding="utf-8")

    assert git_state(checkout=tmp_path / "repo").dirty


def test_a_new_file_makes_the_tree_dirty(tmp_path: Path) -> None:
    # Such as a declaration not yet committed, which is config like any other
    committed(folder=tmp_path / "repo")
    (tmp_path / "repo" / "new.toml").write_text("", encoding="utf-8")

    assert git_state(checkout=tmp_path / "repo").dirty


@pytest.mark.parametrize(
    ("variable", "named"), [("GIT_DIR", ".git"), ("GIT_INDEX_FILE", ".git/index")]
)
def test_git_reads_the_checkout_whatever_repo_the_caller_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str, named: str
) -> None:
    # As a git hook is run, naming the repo or the index of the commit it checks
    sha = committed(folder=tmp_path / "repo")
    committed(folder=tmp_path / "other")
    (tmp_path / "other" / "kept.txt").write_text("other\n", encoding="utf-8")
    git(folder=tmp_path / "other", arguments=("commit", "--quiet", "-am", "other"))
    monkeypatch.setenv(variable, str(tmp_path / "other" / named))

    state = git_state(checkout=tmp_path / "repo")

    assert state.sha == sha
    assert not state.dirty


def test_only_git_variables_are_left_out() -> None:
    environ = {"GIT_WORK_TREE": "elsewhere", "GITHUB_ACTIONS": "true", "PATH": "/bin"}

    assert outside_git(environ=environ) == {"GITHUB_ACTIONS": "true", "PATH": "/bin"}


def test_a_folder_outside_git_is_refused(tmp_path: Path) -> None:
    with pytest.raises(CheckoutError) as raised:
        git_state(checkout=tmp_path)

    assert f"git rev-parse HEAD failed in {tmp_path}: fatal:" in str(raised.value)


def test_the_code_needs_git(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr("shutil.which", lambda _: None)

    with pytest.raises(CheckoutError) as raised:
        git_state(checkout=tmp_path)

    assert "git is not on PATH, so the code a run runs cannot be recorded" in str(
        raised.value
    )


def test_the_code_of_this_checkout() -> None:
    code = checkout_code(source=SOURCE)

    assert code.source == SOURCE
    assert code.environment_hash == environment_hash(
        export=locked_export(project=REPO), python=interpreter()
    )
    state = git_state(checkout=REPO)
    assert code.git_sha == state.sha
    assert code.git_dirty == state.dirty
    assert code.image_digest is None
