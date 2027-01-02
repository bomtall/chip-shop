from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.clean.sheet_periods import WRITTEN
from fryer.core.frozen import FrozenModel
from fryer.core.key_marks import KEY_MARKS
from fryer.core.publications import KEY_MARKED

if TYPE_CHECKING:
    from fryer.core.declaration import Table
    from fryer.core.key_marks import KeyMarks


class Marked(FrozenModel):
    # A key's field as its column's cast is to read it, and whether it ended
    # with the mark
    text: str
    marked: bool


def read_key_marks(*, table: Table, raw: pl.LazyFrame, marks: KeyMarks) -> pl.LazyFrame:
    """Read a key column's fields less the mark the source says they may end with.

    The column is found by whichever of its names the file has. A field that
    ends with the mark, but for the spaces that pad it, is read less it, the
    spaces left for its column's cast to trim, as a key's padding is, and the
    flag the reader adds beside it, key_marked, is true; every other is read
    as written, its flag false, so a file that writes no mark builds the flag
    all false. A field that gives the mark otherwise, as before or within its
    text or twice, or the mark alone, fails the build, rather than be read as
    a key the source did not write.
    """
    present = raw.collect_schema().names()
    keys: list[pl.Expr] = []
    flag = pl.lit(WRITTEN[False])
    for header in headers_of(table=table, names=(marks.column,), present=present):
        texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
        read = {
            text: _field(text=text, header=header, marks=marks)
            for text in texts.collect().to_series()
        }
        written = {text: field.text for text, field in read.items()}
        keys.append(
            pl.col(header).replace_strict(written, return_dtype=pl.String).alias(header)
        )
        marked = [text for text, field in read.items() if field.marked]
        flag = (
            pl.when(pl.col(header).is_in(marked))
            .then(pl.lit(WRITTEN[True]))
            .otherwise(flag)
        )
    return raw.with_columns(*keys, flag.alias(KEY_MARKED))


def _field(*, text: str, header: str, marks: KeyMarks) -> Marked:
    less = text.rstrip()
    marked = less.endswith(marks.mark)
    key = less.removesuffix(marks.mark) if marked else text
    if marks.mark in key or (marked and not key.strip()):
        msg = (
            f"column {header} has {text}, which gives the mark params.{KEY_MARKS}"
            f" names, {marks.mark}, otherwise than once after the key's text, so it"
            " is not read as a key"
        )
        raise CleanError(msg)
    return Marked(text=key, marked=marked)
