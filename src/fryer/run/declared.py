from typing import TYPE_CHECKING, Protocol

from fryer.core.golden import GoldenError, golden_path
from fryer.run.logic import same_code
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import AssetName
    from fryer.core.golden import Golden
    from fryer.core.ids import RunId
    from fryer.run.comparison import Comparison
    from fryer.run.planner import AssetHashes
    from fryer.store.ledger_export import RunRow, VersionRow


class Goldens(Protocol):
    # An asset's golden file, None where there is none, as the code that runs
    # holds it and as the commit a run recorded held it. A commit that cannot be
    # read raises GoldenError

    def now(self, *, asset: AssetName) -> Golden | None: ...

    def at(self, *, commit: str, asset: AssetName) -> Golden | None: ...


def undeclared(  # noqa: PLR0913 - what the ledger holds, and the goldens to read
    *,
    asset: AssetName,
    differing: Sequence[Comparison],
    hashes: AssetHashes,
    versions: Sequence[VersionRow],
    runs: Sequence[RunRow],
    goldens: Goldens,
) -> str | None:
    """Say why a change to an asset's content is not declared; None if it is.

    differing are its keys rebuilt to other content than readers see. A change
    of logic is declared by the pull request that makes it changing the asset's
    golden file, so the golden now must differ from the golden at each commit
    that built what readers see of a key that differs. A key whose published
    content was built by today's code, config and environment changed by its
    data alone, which needs no declaring.
    """
    commits: dict[str, None] = {}
    for each in differing:
        ref = KeyRef(asset=each.asset, key=each.key)
        if same_code(ref=ref, hashes=hashes, held=each.published, versions=versions):
            continue
        commit = _built_at(
            comparison=each,
            versions=versions,
            commits={run.run: run.git_sha for run in runs},
        )
        if commit is None:
            return (
                f"the ledger records no run that built what readers see of"
                f" {each.asset} {each.key}, so its golden then is not known"
            )
        commits[commit] = None
    path = golden_path(asset=asset)
    try:
        now = goldens.now(asset=asset)
        for commit in commits:
            if goldens.at(commit=commit, asset=asset) == now:
                return (
                    f"{path} is unchanged since commit {commit},"
                    " which built what readers see"
                )
    except GoldenError as error:
        return str(error)
    return None


def _built_at(
    *,
    comparison: Comparison,
    versions: Sequence[VersionRow],
    commits: Mapping[RunId, str],
) -> str | None:
    # The commit of the newest version holding what readers see: the last code
    # recorded as making it, whether it built it or rebuilt it the same
    ref = KeyRef(asset=comparison.asset, key=comparison.key)
    runs = [
        version.run
        for version in versions
        if KeyRef(asset=version.asset, key=version.key) == ref
        and version.content_hash == comparison.published
    ]
    return commits.get(runs[-1]) if runs else None
