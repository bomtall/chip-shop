import tomllib
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Self

from pydantic import Field, model_validator

from fryer.core.declaration import RAW_PREFIX, Identifier, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import RunId
from fryer.run.quarantine import judge_download
from fryer.run.runner import BUILD_ERRORS
from fryer.store.disk import DiskStore
from fryer.store.fetch_record import Download, record_fetch
from fryer.store.interface import KeyRef
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.validator import NO_INPUTS, Baseline, Subject, ValidatorName
from tests.examples.golden import (
    EXAMPLES,
    collected,
    declaration,
    declared_table,
    named,
)
from tests.examples.zipped import overlaid, served

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

    from fryer.store.ledger_export import FetchRow
    from fryer.validate.validator import Check

# Beside an example's raw fixture: one file or folder per variant, named by it,
# and what each must be caught by
CORRUPTED = "corrupted"
VARIANTS = "corrupted.toml"
# Any fixed time after every fixture key, as a run judges a key after its period
JUDGED_AT = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
PUBLISHED, FETCHED = RunId("synthetic-run-1"), RunId("synthetic-run-2")
CODE_HASH = "c" * 64


class Caught(FrozenModel):
    # One check that must fail; hashable, so what failed compares as a set
    validator: ValidatorName
    # TOML cannot write None, so a check of the whole table, or of a raw file,
    # leaves it out
    column_name: Identifier | None = None


class Variant(FrozenModel):
    # A fixture key with one defect, and what must catch it: the checks that
    # fail, no more and no fewer, or the build refusing it with this text
    name: Identifier
    key: Key
    caught_by: tuple[Caught, ...] = ()
    build_error: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def _caught_one_way(self) -> Self:
        # A quarantined download, or a key held by its checks, is never built
        # again, and a build that fails leaves no key to check
        if bool(self.caught_by) == (self.build_error is not None):
            msg = f"{self.name} is caught by its checks or by the build, one of them"
            raise ValueError(msg)
        if len(set(self.caught_by)) != len(self.caught_by):
            msg = f"{self.name} names a check more than once"
            raise ValueError(msg)
        return self


class _Variants(FrozenModel):
    variants: tuple[Variant, ...] = Field(min_length=1)


class Found(FrozenModel):
    # What the pipeline found in a variant, as a Variant declares it
    failed: frozenset[Caught]
    build_error: str | None


def variants(*, asset: str) -> tuple[Variant, ...]:
    text = (EXAMPLES / asset / VARIANTS).read_text(encoding="utf-8")
    return _Variants.model_validate(tomllib.loads(text)).variants


def variant_files(*, asset: str) -> dict[str, Path]:
    files = sorted((EXAMPLES / asset / CORRUPTED).iterdir())
    return {named(path=path): path for path in files}


def _caught(*, checks: tuple[Check, ...]) -> frozenset[Caught]:
    return frozenset(
        Caught(validator=check.validator, column_name=check.column_name)
        for check in checks
        if not check.passed
    )


def _fetched(*, store: DiskStore, run: RunId, ref: KeyRef, raw: Path) -> FetchRow:
    download = Download(
        path=raw,
        url="https://data.example.org/example.csv",
        final_url="https://data.example.org/example.csv",
        fetched_at=JUDGED_AT,
        etag=None,
        last_modified=None,
    )
    return record_fetch(
        store=store, run=run, ref=ref, download=download, code_hash=CODE_HASH
    )


def _raw_checks(
    *, asset: str, key: Key, published: Path, raw: Path, location: Path
) -> tuple[Check, ...]:
    # A new download of a key whose fixture readers see now, judged as a run
    # judges one, so a file much smaller than the fixture is caught
    store = DiskStore(location=location)
    ref = KeyRef(asset=f"{RAW_PREFIX}{asset}", key=key)
    before = _fetched(store=store, run=PUBLISHED, ref=ref, raw=published)
    return judge_download(
        declaration=declaration(asset=asset),
        store=store,
        fetch=_fetched(store=store, run=FETCHED, ref=ref, raw=raw),
        published=before.content_hash,
    ).checks


def _table_checks(*, asset: str, key: Key, built: pl.DataFrame) -> tuple[Check, ...]:
    # The validators the declaration attaches, with no baseline, as for a key
    # published for the first time
    table = declared_table(asset=asset)
    data = built.lazy()
    subject = Subject(
        asset=asset,
        key=key,
        data=data,
        inputs=NO_INPUTS,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=JUDGED_AT,
    )
    return tuple(
        validator.check(subject=subject)
        for validator in table_validators(
            table=table, keys=declaration(asset=asset).keys
        )
    )


def judged(
    *, asset: str, key: Key, published: Path, raw: Path, location: Path
) -> Found:
    """Judge a download of a key as a run does: raw, then built, then checked."""
    # Each in a folder of its own, as a key judged against its own fixture
    # is served twice under one name
    folders = location / "download", location / "published"
    for folder in folders:
        folder.mkdir()
    if raw.is_dir():
        raw = overlaid(variant=raw, fixture=published, into=location)
    raw = served(raw=raw, into=folders[0])
    failed = _caught(
        checks=_raw_checks(
            asset=asset,
            key=key,
            published=served(raw=published, into=folders[1]),
            raw=raw,
            location=location,
        )
    )
    if failed:
        # Quarantined, so nothing is built from it
        return Found(failed=failed, build_error=None)
    try:
        built = collected(asset=asset, key=key, raw=raw)
    # As a run fails a build: a file of other columns is refused before a row
    # is read, and a value that does not clean as declared while reading
    except BUILD_ERRORS as error:
        return Found(failed=frozenset(), build_error=str(error))
    return Found(
        failed=_caught(checks=_table_checks(asset=asset, key=key, built=built)),
        build_error=None,
    )
