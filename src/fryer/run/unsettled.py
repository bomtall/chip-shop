from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence
    from collections.abc import Set as AbstractSet

    from fryer.core.ids import RunId
    from fryer.store.disk import DiskStore
    from fryer.store.ledger_export import RunRow


def refuse_unsettled(
    *,
    runs: Sequence[RunRow],
    recorded: AbstractSet[RunId],
    store: DiskStore,
    refusal: type[Exception],
) -> None:
    # A publish readers see that the ledger missed, as a run killed after its
    # swap leaves. The next run settles it, which needs the code's hashes to
    # tell a promotion, and the snapshot it was made over, so nothing else may
    # change what it is settled against first. recorded is each run the
    # ledger holds a snapshot of
    unsettled = [
        each.run
        for each in runs
        if each.run not in recorded and store.is_current(run=each.run)
    ]
    if unsettled:
        msg = (
            f"readers see what run {unsettled[0]} published, which the ledger"
            " has not recorded yet; a run records it, so run fryer run first"
        )
        raise refusal(msg)
