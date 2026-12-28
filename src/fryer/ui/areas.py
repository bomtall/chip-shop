from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.store.objects import ObjectStore
from fryer.ui.shapes import geometry_of

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Key
    from fryer.ui.snapshot import Published

# The ONS's outlines of England's regions, a declared asset, and the key a
# page draws: generalised to 500 m, small enough to send whole to a browser.
# Wales and Scotland have no outline declared, so a map of the regions draws
# England's alone
REGIONS = "ons.regions_december_2023"
OUTLINES = "BUC"
# Five decimal places, about a metre, as no outline generalised to 500 m needs
# more, and every place more is sent to the browser for every corner
PLACES = 5


@dataclass(frozen=True, kw_only=True)
class Area:
    # An area of a boundary asset, by its GSS code and name, with its outline
    # as GeoJSON writes a geometry
    code: str
    name: str
    geometry: dict[str, object]


def areas_of(*, root: Path, boundaries: Published, key: Key) -> tuple[Area, ...] | None:
    # Read from the tree by content, as readers see the key, a boundary asset
    # holding each area's code, name and shape; None when the key is not
    # published, and an area without a shape is left out, as nothing draws it
    content = boundaries.keys.get(key)
    if content is None:
        return None
    rows = (
        ObjectStore(root=root)
        .scan(content=content)
        .select("code", "name", "geometry")
        .drop_nulls("geometry")
        .sort("code")
        .collect()
    )
    return tuple(
        Area(code=code, name=name, geometry=geometry_of(wkb=geometry, places=PLACES))
        for code, name, geometry in rows.iter_rows()
    )
