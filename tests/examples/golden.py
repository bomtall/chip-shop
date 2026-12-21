import tomllib
from pathlib import Path

import polars as pl

from fryer.clean.headerless import scan_headerless_csv
from fryer.clean.table import clean_table
from fryer.core.declaration import Declaration, Key, Table, load_declaration
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, Digest
from fryer.store.disk import DiskStore

REPO = Path(__file__).parents[2]
DATASETS = REPO / "datasets"
# One folder per dataset, named after it: its raw fixture, a file per key, and
# the content hash each key builds to
EXAMPLES = REPO / "examples"
RAW = "raw"
GOLDEN = "golden.toml"
FIXTURE_SUFFIX = ".csv"
HEADING = """\
# The content hash each key's fixture builds to. A change here declares a change
# to the data; it is made only by python -m tests.examples.regenerate
"""


class Golden(FrozenModel):
    content: dict[Key, Digest]


def declaration(*, asset: str) -> Declaration:
    return load_declaration(path=DATASETS / f"{asset}.toml")


def fixtures(*, asset: str) -> dict[Key, Path]:
    # By key, in key order, which is the order of the years
    files = sorted((EXAMPLES / asset / RAW).iterdir())
    return {path.name.removesuffix(FIXTURE_SUFFIX): path for path in files}


def read_golden(*, asset: str) -> Golden:
    text = (EXAMPLES / asset / GOLDEN).read_text(encoding="utf-8")
    return Golden.model_validate(tomllib.loads(text))


def golden_text(*, golden: Golden) -> str:
    lines = [f'"{key}" = "{content}"' for key, content in golden.content.items()]
    return "\n".join([HEADING, "[content]", *lines, ""])


def _table(*, asset: str) -> Table:
    table = declaration(asset=asset).table
    if table is None:
        msg = f"{asset} declares no table, so has nothing to build"
        raise ValueError(msg)
    return table


def cleaned(*, asset: str, raw: Path) -> pl.LazyFrame:
    # The config-driven build of one key
    table = _table(asset=asset)
    return clean_table(table=table, raw=scan_headerless_csv(path=raw, table=table))


def build(*, asset: str, raw: Path, location: Path) -> ContentHash:
    # One key built and kept as the real store keeps it
    table = _table(asset=asset)
    digits = {
        name: column.digits
        for name, column in table.columns.items()
        if column.digits is not None
    }
    return DiskStore(location=location).put_table(
        table=cleaned(asset=asset, raw=raw),
        primary_key=table.primary_key,
        digits=digits,
    )


def every_key(*, asset: str) -> pl.DataFrame:
    # What an example's keys build to, together
    frames = [cleaned(asset=asset, raw=raw) for raw in fixtures(asset=asset).values()]
    return pl.concat(frames).collect()
