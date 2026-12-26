import shutil
from pathlib import Path

import pytest

from fryer.cli.checkout import (
    CHECKOUT,
    DATASETS,
    SOURCE,
    WAIVERS,
    CheckoutCommits,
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


def _copy_tree(*, folder: Path) -> str:
    # A commit holding the checkout's own source, declarations and lock
    committed(folder=folder)
    ignored = shutil.ignore_patterns("__pycache__")
    for name in ("src", "datasets"):
        shutil.copytree(REPO / name, folder / name, ignore=ignored)
    for name in ("pyproject.toml", "uv.lock"):
        shutil.copy(REPO / name, folder / name)
    git(folder=folder, arguments=("add", "."))
    git(folder=folder, arguments=("commit", "--quiet", "-m", "tree"))
    return git(folder=folder, arguments=("rev-parse", "HEAD")).strip()


def test_a_commit_is_written_out_while_it_is_read(tmp_path: Path) -> None:
    folder = tmp_path / "repo"
    sha = _copy_tree(folder=folder)
    # Changed since, and not committed, which the commit does not see
    (folder / "datasets" / "extra.toml").write_text("not read\n", encoding="utf-8")

    with CheckoutCommits(checkout=folder).checked_out(ref="HEAD") as tree:
        written = tree.datasets.parent
        assert tree.code.git_sha == sha
        assert not tree.code.git_dirty
        assert sorted(path.name for path in tree.datasets.iterdir()) == sorted(
            path.name for path in DATASETS.iterdir()
        )
        assert (tree.code.source / "fryer" / "cli" / "checkout.py").is_file()
        # The same lock and interpreter, so the same environment
        assert tree.code.environment_hash == environment_hash(
            export=locked_export(project=REPO), python=interpreter()
        )

    assert not written.exists()


def test_a_commit_requiring_another_uv_has_another_environment(
    tmp_path: Path,
) -> None:
    # As main, once a pull request moves uv on, which the uv that runs refuses
    folder = tmp_path / "repo"
    _copy_tree(folder=folder)
    pyproject = folder / "pyproject.toml"
    required = pyproject.read_text(encoding="utf-8")
    assert 'required-version = "==' in required
    pyproject.write_text(
        required.replace('required-version = "==', 'required-version = "==0.0.1+'),
        encoding="utf-8",
    )
    git(folder=folder, arguments=("commit", "--quiet", "-am", "another uv"))
    pyproject.write_text(required, encoding="utf-8")

    with CheckoutCommits(checkout=folder).checked_out(ref="HEAD") as tree:
        assert tree.code.environment_hash != environment_hash(
            export=locked_export(project=REPO), python=interpreter()
        )


def test_a_ref_that_is_not_a_commit_is_refused(tmp_path: Path) -> None:
    committed(folder=tmp_path / "repo")
    commits = CheckoutCommits(checkout=tmp_path / "repo")

    with (
        pytest.raises(CheckoutError) as raised,
        commits.checked_out(ref="no-such-branch"),
    ):
        pass

    assert "no-such-branch is not a commit in" in str(raised.value)


def test_a_commit_without_the_tree_is_refused(tmp_path: Path) -> None:
    committed(folder=tmp_path / "repo")
    commits = CheckoutCommits(checkout=tmp_path / "repo")

    with pytest.raises(CheckoutError) as raised, commits.checked_out(ref="HEAD"):
        pass

    assert "git archive --format=tar" in str(raised.value)
