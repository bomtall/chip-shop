import os
import shutil
import subprocess
from typing import TYPE_CHECKING

from fryer.cli.checkout import outside_git

if TYPE_CHECKING:
    from pathlib import Path

# A placeholder author, so a commit needs no one's own git config
AUTHOR = ("-c", "user.name=Test", "-c", "user.email=test@example.invalid")


def git(*, folder: Path, arguments: tuple[str, ...]) -> str:
    found = shutil.which("git")
    assert found is not None
    return subprocess.run(  # noqa: S603 - git, with the test's own arguments
        [found, *AUTHOR, "-c", "commit.gpgsign=false", *arguments],
        cwd=folder,
        # Else, run from a commit's hook, it would stage into that commit
        env=outside_git(environ=os.environ),
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def committed(*, folder: Path) -> str:
    # A new repo with one commit, whose SHA is given
    folder.mkdir()
    git(folder=folder, arguments=("init", "--quiet"))
    (folder / "kept.txt").write_text("kept\n", encoding="utf-8")
    git(folder=folder, arguments=("add", "kept.txt"))
    git(folder=folder, arguments=("commit", "--quiet", "-m", "first"))
    return git(folder=folder, arguments=("rev-parse", "HEAD")).strip()
