from collections import Counter
from typing import TYPE_CHECKING

from fryer.clean.error import CleanError

if TYPE_CHECKING:
    from collections.abc import Mapping

    import polars as pl


def rename_columns(*, frame: pl.LazyFrame, names: Mapping[str, str]) -> pl.LazyFrame:
    # Checked against the schema, so a wrong name fails before a row is read
    present = frame.collect_schema().names()
    missing = [old for old in names if old not in present]
    if missing:
        msg = f"{', '.join(missing)} not in the table, so cannot be renamed"
        raise CleanError(msg)
    after = Counter(names.get(name, name) for name in present)
    clashing = sorted(name for name, count in after.items() if count > 1)
    if clashing:
        msg = f"renaming would make more than one column named {', '.join(clashing)}"
        raise CleanError(msg)
    return frame.rename(names)
