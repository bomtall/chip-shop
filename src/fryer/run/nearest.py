from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from fryer.core.declaration import Key


def nearest_first(
    *, order: tuple[Key, ...], key: Key, among: Iterable[Key]
) -> list[Key]:
    # Keys of one asset by how far they are from key in its order, as an
    # asset's keys change slowly over time; on a tie the newer, which is the
    # likelier to resemble what comes next
    at = order.index(key)
    places = [order.index(each) for each in among]
    return [
        order[place]
        for place in sorted(places, key=lambda place: (abs(place - at), -place))
    ]
