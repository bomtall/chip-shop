from typing import TYPE_CHECKING

import polars as pl

from fryer.run.build import digits_of

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName, Key, Table
    from fryer.core.ids import ContentHash
    from fryer.run.code import DerivedBuild
    from fryer.store.disk import DiskStore


def input_frames(
    *, store: DiskStore, reads: Mapping[AssetName, Mapping[Key, ContentHash]]
) -> dict[AssetName, pl.LazyFrame]:
    # Each input as its build reads it, and as its reconciliations judge it:
    # the keys it reads under its mapping, oldest first, as one table. Read
    # from the store by content, so a key is built again from the store alone
    return {
        asset: pl.concat(
            [store.scan_object(content=content) for content in keys.values()]
        )
        for asset, keys in reads.items()
    }


def derive_key(
    *,
    store: DiskStore,
    build: DerivedBuild,
    table: Table,
    inputs: Mapping[AssetName, pl.LazyFrame],
) -> ContentHash:
    # A derived key, kept as any table key is
    return store.put_table(
        table=build.frame(inputs=inputs),
        primary_key=table.primary_key,
        digits=digits_of(table=table),
    )
