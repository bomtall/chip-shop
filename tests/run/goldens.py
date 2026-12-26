from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.core.golden import GoldenError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.core.golden import Golden


@dataclass(frozen=True, kw_only=True)
class FixedGoldens:
    # Each asset's golden now, and at each commit a checkout holds; any other
    # commit is not in it
    now_held: Mapping[AssetName, Golden]
    commits: Mapping[str, Mapping[AssetName, Golden]]

    def now(self, *, asset: AssetName) -> Golden | None:
        return self.now_held.get(asset)

    def at(self, *, commit: str, asset: AssetName) -> Golden | None:
        if commit not in self.commits:
            msg = f"commit {commit} is not in the checkout"
            raise GoldenError(msg)
        return self.commits[commit].get(asset)


# A checkout with no example, at the one commit the tests' code is said to be
# at, so no change is ever declared
UNDECLARED = FixedGoldens(now_held={}, commits={"0" * 40: {}})
