from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.cli.checkout import CheckoutError

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping

    from fryer.cli.checkout import Tree


@dataclass(frozen=True, kw_only=True)
class FixedCommits:
    # Each ref's tree, written out already; any other ref is not a commit
    trees: Mapping[str, Tree]

    @contextmanager
    def checked_out(self, *, ref: str) -> Generator[Tree]:
        if ref not in self.trees:
            msg = f"{ref} is not a commit"
            raise CheckoutError(msg)
        yield self.trees[ref]


# For a command that never reads another commit
NO_COMMITS = FixedCommits(trees={})
