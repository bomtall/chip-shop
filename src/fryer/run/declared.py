from typing import TYPE_CHECKING, Protocol

from fryer.core.frozen import FrozenModel
from fryer.core.golden import GoldenError, golden_path
from fryer.run.logic import same_code
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import AssetName
    from fryer.core.golden import Golden
    from fryer.core.ids import ContentHash, RunId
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
    built = _commits(
        published={
            KeyRef(asset=each.asset, key=each.key): each.published
            for each in differing
            if not same_code(
                ref=KeyRef(asset=each.asset, key=each.key),
                hashes=hashes,
                held=each.published,
                versions=versions,
            )
        },
        versions=versions,
        runs=runs,
    )
    if built.unknown is not None:
        return (
            f"the ledger records no run that built what readers see of"
            f" {built.unknown.asset} {built.unknown.key}, so its golden then is not"
            " known"
        )
    path = golden_path(asset=asset)
    try:
        now = goldens.now(asset=asset)
        for commit in built.commits:
            if goldens.at(commit=commit, asset=asset) == now:
                return (
                    f"{path} is unchanged since commit {commit},"
                    " which built what readers see"
                )
    except GoldenError as error:
        return str(error)
    return None


def unchanged(  # noqa: PLR0913 - what the ledger holds, and the goldens to read
    *,
    asset: AssetName,
    changed: Sequence[KeyRef],
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
    runs: Sequence[RunRow],
    goldens: Goldens,
) -> bool:
    """Say whether the goldens hold that a change of an asset's logic changes nothing.

    changed are its keys readers see as built by other code, config or
    environment than now. Only when the golden now is the golden at every
    commit that built what readers see of them may a proof weaker than full
    stand for rebuilding them: a golden changed since declares a change, which
    is promoted only once every key is rebuilt, and one that cannot be read,
    or a commit not known, says nothing either way.
    """
    built = _commits(
        published={ref: snapshot[ref] for ref in changed},
        versions=versions,
        runs=runs,
    )
    if built.unknown is not None:
        return False
    try:
        now = goldens.now(asset=asset)
        return all(
            goldens.at(commit=commit, asset=asset) == now for commit in built.commits
        )
    except GoldenError:
        return False


class _Commits(FrozenModel):
    # The commits that built what readers see of some keys, in the order first
    # found, or the first key the ledger records no run building
    commits: tuple[str, ...]
    unknown: KeyRef | None


def _commits(
    *,
    published: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
    runs: Sequence[RunRow],
) -> _Commits:
    by_run = {run.run: run.git_sha for run in runs}
    commits: dict[str, None] = {}
    for ref, held in published.items():
        commit = _built_at(ref=ref, held=held, versions=versions, commits=by_run)
        if commit is None:
            return _Commits(commits=(), unknown=ref)
        commits[commit] = None
    return _Commits(commits=tuple(commits), unknown=None)


def _built_at(
    *,
    ref: KeyRef,
    held: ContentHash,
    versions: Sequence[VersionRow],
    commits: Mapping[RunId, str],
) -> str | None:
    # The commit of the newest version holding what readers see: the last code
    # recorded as making it, whether it built it or rebuilt it the same
    runs = [
        version.run
        for version in versions
        if KeyRef(asset=version.asset, key=version.key) == ref
        and version.content_hash == held
    ]
    return commits.get(runs[-1]) if runs else None
