from typing import TYPE_CHECKING

import polars as pl

from fryer.store.interface import StoreError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName, Key


def joined(*, asset: AssetName, scans: Mapping[Key, pl.LazyFrame]) -> pl.LazyFrame:
    # Sorted by key, so the same keys are always the same frame. Every read of
    # an asset joins its keys here, so each store and fryer.read refuse keys of
    # different schemas alike, now, from each file's footer, rather than fail
    # when the frame is collected with an error that names neither the asset
    # nor a key
    ordered = {key: scans[key] for key in sorted(scans)}
    schemas = {key: scan.collect_schema() for key, scan in ordered.items()}
    first, *rest = schemas
    differing = [key for key in rest if schemas[key] != schemas[first]]
    if differing:
        listed = "\n".join(
            f"  {key}: {dict(schemas[key])}" for key in [first, *differing]
        )
        msg = f"the keys of {asset} do not share one schema:\n{listed}"
        raise StoreError(msg)
    return pl.concat(ordered.values())
