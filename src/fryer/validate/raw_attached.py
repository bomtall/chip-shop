from typing import TYPE_CHECKING

from fryer.validate.raw_checks import (
    RawFieldCount,
    RawNotEmpty,
    RawNotHtml,
    RawSizeChange,
)

if TYPE_CHECKING:
    from fryer.core.declaration import Declaration
    from fryer.validate.raw import RawValidator


class RawValidatorsError(Exception):
    pass


def raw_validators(*, declaration: Declaration) -> tuple[RawValidator, ...]:
    """Every validator a source's raw file is judged by, from its declaration."""
    if declaration.source is None:
        msg = f"{declaration.name} fetches nothing, so has no raw file to judge"
        raise RawValidatorsError(msg)
    every = (
        RawNotEmpty(),
        RawSizeChange(max_shrink=declaration.source.max_shrink),
    )
    table = declaration.table
    if table is None or declaration.build is not None:
        # Bytes that a build of its own reads, or that nothing reads as a table,
        # have no shape declared to judge
        return every
    # The config-driven build reads the file as CSV, a field for each declared
    # column, so an error page or a row of another width would not build
    return (*every, RawNotHtml(), RawFieldCount(fields=len(table.columns)))
