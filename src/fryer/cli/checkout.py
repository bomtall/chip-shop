import io
import os
import shutil
import subprocess
import tarfile
import tempfile
import tomllib
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from fryer.core.data_id import environment_hash, interpreter, locked_export
from fryer.core.frozen import FrozenModel
from fryer.core.golden import GoldenError, golden_path, parse_golden
from fryer.run.code import Code

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping
    from contextlib import AbstractContextManager

    from fryer.core.declaration import AssetName
    from fryer.core.golden import Golden

# The folder holding the fryer package, read as source for the code hashes.
# fryer runs from a checkout, installed in place, so its datasets, its lock and
# its git history are those of the code that runs
SOURCE = Path(__file__).parents[2]
CHECKOUT = SOURCE.parent
DATASETS = CHECKOUT / "datasets"
WAIVERS = CHECKOUT / "waivers.toml"
# What decides a commit's data ids: its source, its declarations and its lock
TREE = ("src", "datasets", "pyproject.toml", "uv.lock")
# The marimo apps, one per console page, the subject dashboards in a folder
# within it, all served together
CONSOLE = CHECKOUT / "console"


class CheckoutError(Exception):
    pass


class GitState(FrozenModel):
    sha: str
    # Anything uncommitted, new files too: an untracked declaration is config
    dirty: bool


def checkout_code(*, source: Path) -> Code:
    # Worked out once, before a run or a plan, as it runs uv and git
    checkout = source.parent
    git = git_state(checkout=checkout)
    return Code(
        source=source,
        environment_hash=environment_hash(
            export=locked_export(project=checkout), python=interpreter()
        ),
        git_sha=git.sha,
        git_dirty=git.dirty,
        # Recorded once fryer runs in the image, from step 11.1
        image_digest=None,
    )


@dataclass(frozen=True, kw_only=True)
class CheckoutGoldens:
    # The goldens of the code that runs, from its files, and as each commit a
    # run recorded held them, from git, so promotion reads the diff that
    # declared a change (fryer.run.declared)
    checkout: Path

    def now(self, *, asset: AssetName) -> Golden | None:
        path = golden_path(asset=asset)
        file = self.checkout / path
        if not file.is_file():
            return None
        return parse_golden(text=file.read_text(encoding="utf-8"), where=str(path))

    def at(self, *, commit: str, asset: AssetName) -> Golden | None:
        path = golden_path(asset=asset)
        try:
            # Refused before a commit can be read as an option or a range
            _git(
                checkout=self.checkout,
                arguments=("rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}"),
            )
        except CheckoutError as error:
            msg = (
                f"commit {commit} is not in {self.checkout}, so its {path}"
                " cannot be read"
            )
            raise GoldenError(msg) from error
        listed = _git(
            checkout=self.checkout,
            arguments=("ls-tree", "--name-only", commit, "--", str(path)),
        )
        if not listed.strip():
            return None
        text = _git(checkout=self.checkout, arguments=("show", f"{commit}:{path}"))
        return parse_golden(text=text, where=f"{path} at commit {commit}")


class Tree(FrozenModel):
    # Another commit's code and declarations, written out to be read, never run
    code: Code
    datasets: Path


class Commits(Protocol):
    # A commit, such as main, written out for as long as it is read

    def checked_out(self, *, ref: str) -> AbstractContextManager[Tree]: ...


@dataclass(frozen=True, kw_only=True)
class CheckoutCommits:
    # From git, without touching the checkout's own files, index or worktrees
    checkout: Path

    @contextmanager
    def checked_out(self, *, ref: str) -> Generator[Tree]:
        try:
            # Refused before a ref can be read as an option or a range
            sha = _git(
                checkout=self.checkout,
                arguments=("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"),
            ).strip()
        except CheckoutError as error:
            msg = f"{ref} is not a commit in {self.checkout}"
            raise CheckoutError(msg) from error
        archive = _git_bytes(
            checkout=self.checkout,
            arguments=("archive", "--format=tar", sha, "--", *TREE),
        )
        with tempfile.TemporaryDirectory() as directory:
            into = Path(directory)
            with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
                # The data filter refuses links and paths that leave the folder
                tar.extractall(into, filter="data")
            yield Tree(
                code=Code(
                    source=into / "src",
                    environment_hash=self._environment(commit=into),
                    git_sha=sha,
                    git_dirty=False,
                    image_digest=None,
                ),
                datasets=into / "datasets",
            )

    def _environment(self, *, commit: Path) -> str:
        required = _required_uv(project=commit)
        if required != _required_uv(project=self.checkout):
            # The uv that runs refuses a project requiring another, and production
            # runs the new uv on every asset, so the commit's environment counts
            # as changed, as a hash no export can give
            return environment_hash(
                export=f"another uv required: {required}", python=interpreter()
            )
        return environment_hash(
            export=locked_export(project=commit), python=interpreter()
        )


def _required_uv(*, project: Path) -> object:
    settings = tomllib.loads((project / "pyproject.toml").read_text(encoding="utf-8"))
    return settings.get("tool", {}).get("uv", {}).get("required-version")


def git_state(*, checkout: Path) -> GitState:
    return GitState(
        sha=_git(checkout=checkout, arguments=("rev-parse", "HEAD")).strip(),
        dirty=bool(_git(checkout=checkout, arguments=("status", "--porcelain"))),
    )


def _git(*, checkout: Path, arguments: tuple[str, ...]) -> str:
    return _git_bytes(checkout=checkout, arguments=arguments).decode()


def _git_bytes(*, checkout: Path, arguments: tuple[str, ...]) -> bytes:
    git = shutil.which("git")
    if git is None:
        msg = "git is not on PATH, so the code a run runs cannot be recorded"
        raise CheckoutError(msg)
    try:
        return subprocess.run(  # noqa: S603 - a fixed command, with no input from outside
            [git, *arguments],
            cwd=checkout,
            env=outside_git(environ=os.environ),
            check=True,
            capture_output=True,
        ).stdout
    except subprocess.CalledProcessError as error:
        why = error.stderr.decode().strip()
        msg = f"git {' '.join(arguments)} failed in {checkout}: {why}"
        raise CheckoutError(msg) from error


def outside_git(*, environ: Mapping[str, str]) -> dict[str, str]:
    # Run from a git hook or alias, git is told which repo and index to use, such
    # as a worktree's index while it commits; git finds the checkout's own here
    return {
        name: value for name, value in environ.items() if not name.startswith("GIT_")
    }
