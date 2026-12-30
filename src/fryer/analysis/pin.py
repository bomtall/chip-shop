from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fryer.core.ids import RunId


def pin_note(*, at: RunId | None) -> str:
    # Said above what a notebook shows, so a reader knows whether it can be
    # read again as it is, and as of which run
    if at is None:
        return (
            "Read from what readers see now, pinned to no run, so a later run may"
            " change it. Set `at` to a run's id to read that run's snapshot."
        )
    return (
        f"Read as of run `{at}`: the snapshot that run published, whatever has"
        " run since."
    )
