from typing import TYPE_CHECKING, Protocol

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from contextlib import AbstractContextManager
    from pathlib import Path
    from typing import BinaryIO

    import polars as pl

    from fryer.core.ids import ContentHash, RunId


class KeyRef(FrozenModel):
    asset: AssetName
    key: Key


class StoreError(Exception):
    pass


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
