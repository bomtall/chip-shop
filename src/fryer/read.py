import os
from typing import TYPE_CHECKING

from fryer.core.settings import current_user, load_settings
from fryer.store.lookup import scan_locations

if TYPE_CHECKING:
    import polars as pl

    from fryer.core.declaration import AssetName
    from fryer.core.ids import RunId


def read(*, asset: AssetName, at: RunId | None = None) -> pl.LazyFrame:
    """Every published key of a table asset, as one frame, now or as of a run.

    Looked up in the write location first, then in each read location in
    order, as the settings give them; never by a path.
    """
    settings = load_settings(environ=os.environ, user=current_user())
    return scan_locations(locations=settings.lookup, asset=asset, at=at)
