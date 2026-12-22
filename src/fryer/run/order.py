from typing import TYPE_CHECKING

from fryer.run.output import KeyState

if TYPE_CHECKING:
    from fryer.run.output import PlannedKey

# The states a run works on; the rest cost nothing and are never cut
WORKED = frozenset({KeyState.STALE, KeyState.MISSING, KeyState.FAILED})
# Within an asset: a stale key before a missing one, as readers already use what
# it replaces, then a retry, which may fail again; then the keys with nothing to do
_STATES = (
    KeyState.STALE,
    KeyState.MISSING,
    KeyState.FAILED,
    KeyState.UNAVAILABLE,
    KeyState.CURRENT,
)


def ordered(*, keys: tuple[PlannedKey, ...]) -> tuple[PlannedKey, ...]:
    # Assets keep the order given, inputs before what reads them, and each
    # asset's keys go newest first, so recent data is usable while history fills
    # in. Keys of one step sort in time order as text, so newest is last as text
    assets = list(dict.fromkeys(each.asset for each in keys))
    newest = sorted(keys, key=lambda each: each.key, reverse=True)
    return tuple(
        sorted(
            newest,
            key=lambda each: (assets.index(each.asset), _STATES.index(each.state)),
        )
    )
