from pathlib import Path

import pytest

from fryer.cli.checkout import (
    CHECKOUT,
    DATASETS,
    SOURCE,
    WAIVERS,
    CheckoutError,
    CheckoutGoldens,
    checkout_code,
    git_state,
    outside_git,
)
from fryer.core.data_id import environment_hash, interpreter, locked_export
from fryer.core.golden import Golden, GoldenError, golden_path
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


SALES = "land_registry.price_paid"
OLD = Golden(content={"2013": "a" * 64})
NEW = Golden(content={"2013": "b" * 64})


def _write_golden(*, folder: Path, golden: Golden) -> None:
    path = folder / golden_path(asset=SALES)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f'[content]\n"2013" = "{golden.content["2013"]}"\n', encoding="utf-8"
    )


def _golden_commit(*, folder: Path, golden: Golden) -> str:
    _write_golden(folder=folder, golden=golden)
    git(folder=folder, arguments=("add", "examples"))
    git(folder=folder, arguments=("commit", "--quiet", "-m", "golden"))
    return git(folder=folder, arguments=("rev-parse", "HEAD")).strip()


def test_a_golden_is_read_as_the_checkout_holds_it_and_as_each_commit_did(
    tmp_path: Path,
) -> None:
    folder = tmp_path / "repo"
    before = committed(folder=folder)
    old = _golden_commit(folder=folder, golden=OLD)
    # Changed, and not committed yet, as in a personal space
    _write_golden(folder=folder, golden=NEW)
    goldens = CheckoutGoldens(checkout=folder)

    assert goldens.now(asset=SALES) == NEW
    assert goldens.at(commit=old, asset=SALES) == OLD
    # A commit from before the example was added has none
    assert goldens.at(commit=before, asset=SALES) is None
    assert goldens.now(asset="ons.postcode_directory") is None


def test_a_commit_not_in_the_checkout_is_refused(tmp_path: Path) -> None:
    committed(folder=tmp_path / "repo")
    goldens = CheckoutGoldens(checkout=tmp_path / "repo")

    with pytest.raises(GoldenError) as raised:
        goldens.at(commit="f" * 40, asset=SALES)

    assert f"commit {'f' * 40} is not in" in str(raised.value)


def test_a_golden_that_does_not_read_is_refused(tmp_path: Path) -> None:
    folder = tmp_path / "repo"
    committed(folder=folder)
    path = folder / golden_path(asset=SALES)
    path.parent.mkdir(parents=True)
    path.write_text('[content]\n"2013" = "not a hash"\n', encoding="utf-8")
    git(folder=folder, arguments=("add", "examples"))
    git(folder=folder, arguments=("commit", "--quiet", "-m", "broken"))
    sha = git(folder=folder, arguments=("rev-parse", "HEAD")).strip()

    with pytest.raises(GoldenError) as raised:
        CheckoutGoldens(checkout=folder).at(commit=sha, asset=SALES)

    assert f"golden.toml at commit {sha} is not a golden file" in str(raised.value)
