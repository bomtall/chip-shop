import tempfile
import tomllib
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.declaration import (
    RAW_PREFIX,
    AssetName,
    Declaration,
    DiscoveredKeys,
    Key,
    Source,
    Table,
)
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, Digest
from fryer.core.load import load_declaration
from fryer.fetch.listing import offered as listing_offers
from fryer.run.build import configured, digits_of
from fryer.store.disk import DiskStore
from tests.examples.zipped import served

if TYPE_CHECKING:
    from collections.abc import Generator

REPO = Path(__file__).parents[2]
DATASETS = REPO / "datasets"
# One folder per dataset, named after it: its raw fixture, a file or a folder
# per key, named by it, and the content hash each key builds to
EXAMPLES = REPO / "examples"
RAW = "raw"
GOLDEN = "golden.toml"
# Beside the raw fixture of a dataset that discovers its keys: its source's
# listing as the source serves it, trimmed, and with no real data in it
LISTING = "listing.json"
ASSETS = sorted(folder.name for folder in EXAMPLES.iterdir())
# The one command that writes every golden; a golden that differs from what
# it writes fails the tests, so its diff is how a change of output is declared
REGENERATE = "python -m tests.examples.regenerate"
STALE = f"is out of date: run uv run {REGENERATE} and review the diff"
HEADING = f"""\
# The content hash each key's fixture builds to. A change here declares a change
# to the data; it is made only by {REGENERATE}
"""


class Golden(FrozenModel):
    content: dict[Key, Digest]


def declaration(*, asset: str) -> Declaration:
    return load_declaration(path=DATASETS / f"{asset}.toml")


def named(*, path: Path) -> str:
    # A fixture's name, as 2024 for 2024.csv, 2.0.2 for 2.0.2.csv, or 2024-05
    # for a folder
    return path.name if path.is_dir() else path.stem


def offered() -> dict[AssetName, frozenset[Key]]:
    # What each example that discovers its keys finds in its listing
    found: dict[AssetName, frozenset[Key]] = {}
    for asset in ASSETS:
        declared = declaration(asset=asset)
        keys = declared.keys
        if not isinstance(keys, DiscoveredKeys) or declared.source is None:
            continue
        text = (EXAMPLES / asset / LISTING).read_text(encoding="utf-8")
        found[f"{RAW_PREFIX}{asset}"] = frozenset(
            listing_offers(text=text, source=declared.source, keys=keys)
        )
    return found


def fixtures(*, asset: str) -> dict[Key, Path]:
    # By key, in key order, which is the order of the periods
    files = sorted((EXAMPLES / asset / RAW).iterdir())
    return {named(path=path): path for path in files}


def read_golden(*, asset: str) -> Golden:
    text = (EXAMPLES / asset / GOLDEN).read_text(encoding="utf-8")
    return Golden.model_validate(tomllib.loads(text))


def golden_text(*, golden: Golden) -> str:
    lines = [f'"{key}" = "{content}"' for key, content in golden.content.items()]
    return "\n".join([HEADING, "[content]", *lines, ""])


def declared_table(*, asset: str) -> Table:
    table = declaration(asset=asset).table
    if table is None:
        msg = f"{asset} declares no table, so has nothing to build"
        raise ValueError(msg)
    return table


def declared_source(*, asset: str) -> Source:
    source = declaration(asset=asset).source
    if source is None:
        msg = f"{asset} declares no source, so has no raw fixture"
        raise ValueError(msg)
    return source


@contextmanager
def cleaned(*, asset: str, key: Key, raw: Path) -> Generator[pl.LazyFrame]:
    # The config-driven build of one key, from its fixture as the source serves it
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        with configured(
            source=declared_source(asset=asset),
            table=declared_table(asset=asset),
            key=key,
            raw=served(raw=raw, into=work),
            work=work,
        ) as frame:
            yield frame


def collected(*, asset: str, key: Key, raw: Path) -> pl.DataFrame:
    with cleaned(asset=asset, key=key, raw=raw) as frame:
        return frame.collect()


def build(*, asset: str, key: Key, raw: Path, location: Path) -> ContentHash:
    # One key built and kept as the real store keeps it
    table = declared_table(asset=asset)
    with cleaned(asset=asset, key=key, raw=raw) as frame:
        return DiskStore(location=location).put_table(
            table=frame,
            primary_key=table.primary_key,
            digits=digits_of(table=table),
        )


def every_key(*, asset: str) -> pl.DataFrame:
    # What an example's keys build to, together
    frames = [
        collected(asset=asset, key=key, raw=raw)
        for key, raw in fixtures(asset=asset).items()
    ]
    return pl.concat(frames)
