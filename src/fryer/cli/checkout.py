import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.core.data_id import environment_hash, interpreter, locked_export
from fryer.core.frozen import FrozenModel
from fryer.core.golden import GoldenError, golden_path, parse_golden
from fryer.run.code import Code

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.core.golden import Golden

# The folder holding the fryer package, read as source for the code hashes.
# fryer runs from a checkout, installed in place, so its datasets, its lock and
# its git history are those of the code that runs
SOURCE = Path(__file__).parents[2]
CHECKOUT = SOURCE.parent
DATASETS = CHECKOUT / "datasets"
WAIVERS = CHECKOUT / "waivers.toml"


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


def git_state(*, checkout: Path) -> GitState:
    return GitState(
        sha=_git(checkout=checkout, arguments=("rev-parse", "HEAD")).strip(),
        dirty=bool(_git(checkout=checkout, arguments=("status", "--porcelain"))),
    )


def _git(*, checkout: Path, arguments: tuple[str, ...]) -> str:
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
            text=True,
        ).stdout
    except subprocess.CalledProcessError as error:
        msg = f"git {' '.join(arguments)} failed in {checkout}: {error.stderr.strip()}"
        raise CheckoutError(msg) from error


def outside_git(*, environ: Mapping[str, str]) -> dict[str, str]:
    # Run from a git hook or alias, git is told which repo and index to use, such
    # as a worktree's index while it commits; git finds the checkout's own here
    return {
        name: value for name, value in environ.items() if not name.startswith("GIT_")
    }
