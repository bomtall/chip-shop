import csv
import io
import tempfile
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.cast import ISO_DATE
from fryer.clean.written import EMPTY
from fryer.core.clock import FrozenClock
from fryer.core.declaration import (
    RAW_PREFIX,
    AssetName,
    Declaration,
    DiscoveredKeys,
    DType,
    Key,
    ListedKeys,
    Source,
    Table,
)
from fryer.core.golden import EXAMPLES as EXAMPLES_FOLDER
from fryer.core.golden import Golden, golden_path, parse_golden
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.core.load import load_declaration
from fryer.fetch.listing import offered as listing_offers
from fryer.run.build import configured, digits_of
from fryer.run.code import derived_build
from fryer.run.derived import derive_key, input_frames
from fryer.store.disk import DiskStore
from tests.examples.zipped import served

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping
    from datetime import date

    from fryer.core.declaration import Column
    from fryer.core.ids import ContentHash

REPO = Path(__file__).parents[2]
DATASETS = REPO / "datasets"
# One folder per dataset, named after it: its raw fixture, a file or a folder
# per key, named by it, and the content hash each key builds to
EXAMPLES = REPO / EXAMPLES_FOLDER
RAW = "raw"
# Beside the raw fixture of a dataset that discovers its keys: its source's
# listing as the source serves it, trimmed, and with no real data in it
LISTING = "listing.json"
# Beside a derived asset's golden: a fixture of each input whose own example
# would not do, as one whose sales are at postcodes the directory's example
# does not hold, laid out as that input's raw fixture is
INPUTS = "inputs"
# Any fixed time after every fixture key, so the keys listed do not change,
# and a run judges a key after its period, as it would
AFTER_EVERY_KEY = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
ASSETS = sorted(folder.name for folder in EXAMPLES.iterdir())
# The one command that writes every golden; a golden that differs from what
# it writes fails the tests, so its diff is how a change of output is declared
REGENERATE = "python -m tests.examples.regenerate"
STALE = f"is out of date: run uv run {REGENERATE} and review the diff"
HEADING = f"""\
# The content hash each key's fixture builds to. A change here declares a change
# to the data; it is made only by {REGENERATE}
"""


def declaration(*, asset: str) -> Declaration:
    return load_declaration(path=DATASETS / f"{asset}.toml")


# An example of a dataset that fetches is a raw fixture; one of an asset built
# from others is the examples of what it reads
SOURCED = [asset for asset in ASSETS if declaration(asset=asset).source is not None]
DERIVED = [asset for asset in ASSETS if asset not in SOURCED]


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
            listing_offered(text=text, source=declared.source, keys=keys)
        )
    return found


def listing_offered(*, text: str, source: Source, keys: ListedKeys) -> dict[Key, str]:
    # What an example's listing offers, a refusal naming the url its listing
    # declares, as the example stands for whichever answer a run reads
    return listing_offers(text=text, source=source, keys=keys, asked=keys.listing.url)


def fixtures(*, asset: str) -> dict[Key, Path]:
    return _by_key(folder=EXAMPLES / asset / RAW)


def _by_key(*, folder: Path) -> dict[Key, Path]:
    # By key, in key order, which is the order of the periods, and not by
    # file name, which puts 2025-Q3-revised-2026-02-12.csv before 2025-Q3.csv
    by_key = {named(path=path): path for path in folder.iterdir()}
    return {key: by_key[key] for key in sorted(by_key)}


def input_fixtures(*, asset: str, read: AssetName) -> dict[Key, Path]:
    # A derived example's own fixture of an input, else the input's example
    own = EXAMPLES / asset / INPUTS / read
    return _by_key(folder=own if own.is_dir() else EXAMPLES / read / RAW)


def derived_keys(*, asset: str) -> dict[Key, Mapping[AssetName, tuple[Key, ...]]]:
    # Each key the graph expects of a derived asset whose every read has a
    # fixture, with the keys it reads
    listing = expected_keys(
        graph=load_graph(directory=DATASETS),
        clock=FrozenClock(at=AFTER_EVERY_KEY),
        discovered=offered(),
    )
    return {
        each.key: each.reads
        for each in listing[asset]
        if all(
            set(keys) <= set(input_fixtures(asset=asset, read=read))
            for read, keys in each.reads.items()
        )
    }


def example_keys(*, asset: str) -> list[Key]:
    if asset in SOURCED:
        return list(fixtures(asset=asset))
    return list(derived_keys(asset=asset))


def read_golden(*, asset: str) -> Golden:
    path = golden_path(asset=asset)
    return parse_golden(text=(REPO / path).read_text(encoding="utf-8"), where=str(path))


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
            primary_key=table.built_key(),
            digits=digits_of(table=table),
        )


def derived_inputs(
    *, asset: str, key: Key, location: Path
) -> dict[AssetName, pl.LazyFrame]:
    # What a derived key reads, each input key built from its fixture and kept
    # as a run keeps it, read as a run reads it
    reads = {
        read: {
            each: build(
                asset=read,
                key=each,
                raw=input_fixtures(asset=asset, read=read)[each],
                location=location,
            )
            for each in keys
        }
        for read, keys in derived_keys(asset=asset)[key].items()
    }
    return input_frames(store=DiskStore(location=location), reads=reads)


def derive(*, asset: str, key: Key, location: Path) -> ContentHash:
    # One derived key built from its inputs' fixtures, as a run builds it
    return derive_key(
        store=DiskStore(location=location),
        build=derived_build(declaration=declaration(asset=asset)),
        table=declared_table(asset=asset),
        inputs=derived_inputs(asset=asset, key=key, location=location),
    )


def built(*, asset: str, key: Key, location: Path) -> ContentHash:
    # Any example's key, fetched or derived
    if asset in SOURCED:
        return build(
            asset=asset, key=key, raw=fixtures(asset=asset)[key], location=location
        )
    return derive(asset=asset, key=key, location=location)


def csv_rows(*, path: Path) -> list[dict[str, str]]:
    # A fixture of CSV with a header row, each row by the header's names
    text = path.read_text(encoding="utf-8")
    return list(csv.DictReader(io.StringIO(text, newline="")))


def as_written(*, text: str, column: Column) -> str | int | float | date | None:
    # What a field of CSV builds to, as the source writes it: an empty one is
    # null, a number its value, a date as its time format reads it, and text
    # itself without the spaces around it
    if text == EMPTY:
        return None
    match column.dtype:
        case DType.I64:
            return int(text)
        case DType.F64:
            return float(text)
        case DType.DATE:
            written = ISO_DATE if column.time_format is None else column.time_format
            return datetime.strptime(text, written).replace(tzinfo=UTC).date()
        case _:
            return text.strip()


def every_key(*, asset: str) -> pl.DataFrame:
    # What an example's keys build to, together
    frames = [
        collected(asset=asset, key=key, raw=raw)
        for key, raw in fixtures(asset=asset).items()
    ]
    return pl.concat(frames)
