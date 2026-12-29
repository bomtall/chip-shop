from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Mapping

    import marimo


class ReportError(Exception):
    pass


def notebook_table(
    *, app: marimo.App, inputs: Mapping[str, pl.LazyFrame], output: str
) -> pl.LazyFrame:
    # The notebook run headless, as a script, given inputs in place of what
    # its reading cell defines, so it reads the objects the key's data id
    # names, not whatever fryer.read finds now; what one of its cells
    # defines is the key's table
    _, defined = app.run(defs=dict(inputs))
    table = defined.get(output)
    if not isinstance(table, pl.DataFrame):
        msg = f"the notebook defines no table named {output}"
        raise ReportError(msg)
    return table.lazy()
