from typing import TYPE_CHECKING, Protocol, Self

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from contextlib import AbstractContextManager
    from pathlib import Path
    from typing import BinaryIO

    import polars as pl

    from fryer.core.ids import ContentHash, RunId


class Keyed(Protocol):
    # Anything that names one key of one asset, such as a ledger row or a plan's key
    @property
    def asset(self) -> AssetName: ...

    @property
    def key(self) -> Key: ...


class KeyRef(FrozenModel):
    asset: AssetName
    key: Key

    @classmethod
    def of(cls, *, item: Keyed) -> Self:
        return cls(asset=item.asset, key=item.key)

    @classmethod
    def all_of(cls, *, reads: Mapping[AssetName, Sequence[Key]]) -> tuple[Self, ...]:
        # Every key a key reads, asset by asset, each asset's oldest first
        return tuple(
            cls(asset=asset, key=key) for asset, keys in reads.items() for key in keys
        )

    @property
    def named(self) -> str:
        # As a person reads it in a message: land_registry.price_paid 2024
        return f"{self.asset} {self.key}"


class StoreError(Exception):
    pass


def raw_has_no_table(*, asset: AssetName) -> StoreError:
    # One refusal for every way of scanning, so a raw asset reads as raw, not
    # as an object missing from the store
    msg = f"{asset} is raw, so it has no table to scan"
    return StoreError(msg)


class Store(Protocol):
    # One store holds one access class of one space, so no method names either

    def put_raw(self, *, source: Path) -> ContentHash:
        """Keep the file's bytes; the same bytes are kept once."""
        ...

    def open_raw(self, *, content: ContentHash) -> AbstractContextManager[BinaryIO]:
        """Read back bytes kept by put_raw."""
        ...

    def put_table(
        self,
        *,
        table: pl.LazyFrame,
        primary_key: Sequence[str],
        digits: Mapping[str, int],
    ) -> ContentHash:
        """Keep a table, unpublished; the same rows are kept once, in any order.

        digits gives each float column the significant digits it is hashed to.
        """
        ...

    def publish(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None:
        """Make a new snapshot: the current one with these keys pointed anew."""
        ...

    def resolve(
        self, *, asset: AssetName, at: RunId | None = None
    ) -> Mapping[Key, ContentHash]:
        """Each published key of an asset, as of a run or now."""
        ...

    def scan(self, *, asset: AssetName, at: RunId | None = None) -> pl.LazyFrame:
        """Every published key of a table asset, as one frame."""
        ...
