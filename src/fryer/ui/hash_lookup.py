from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.cli.tables import timestamp
from fryer.core.declaration import RAW_PREFIX
from fryer.core.frozen import FrozenModel
from fryer.run.status import published_snapshots
from fryer.ui.data_graph import asset_hash
from fryer.ui.versions import data_id_parts

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    from fryer.core.declaration import AssetName, Key
    from fryer.core.ids import RunId
    from fryer.store.exported import Exported


class HashKind(StrEnum):
    CONTENT_HASH = auto()
    RAW_HASH = auto()
    DATA_ID = auto()
    CODE_HASH = auto()
    CONFIG_HASH = auto()
    ENVIRONMENT_HASH = auto()
    INPUTS_HASH = auto()
    ASSET_HASH = auto()
    RUN_ID = auto()
    GIT_SHA = auto()
    IMAGE_DIGEST = auto()


# What each kind is, as the console tells a person who pasted one
MEANINGS: Mapping[HashKind, str] = {
    HashKind.CONTENT_HASH: "the content hash of a built key: the hash of its rows",
    HashKind.RAW_HASH: "the hash of a fetched file's bytes, which names its raw key",
    HashKind.DATA_ID: (
        "a data id: the hash of the code, config, environment and inputs a key"
        " was built by"
    ),
    HashKind.CODE_HASH: "a code hash: the hash of the code that built or fetched a key",
    HashKind.CONFIG_HASH: "a config hash: the hash of an asset's declaration",
    HashKind.ENVIRONMENT_HASH: (
        "an environment hash: the hash of the locked packages and the interpreter"
    ),
    HashKind.INPUTS_HASH: "an inputs hash: the hash of every key a build read",
    HashKind.ASSET_HASH: "an asset hash: the hash of every key hash of an asset",
    HashKind.RUN_ID: "a run id, which names a run by when it started",
    HashKind.GIT_SHA: "a git commit, the code a run ran",
    HashKind.IMAGE_DIGEST: "an image digest, the container image a run ran in",
}


class LookupOutcome(StrEnum):
    NOTHING_ASKED = auto()
    UNKNOWN = auto()
    FOUND = auto()
    # A prefix of more than one hash, so too short to say which
    AMBIGUOUS = auto()


class Sighting(FrozenModel):
    # One place a hash appears in the ledger export
    value: str
    kind: HashKind
    # As a person reads it, such as the asset and key and the run
    where: str


class Explained(FrozenModel):
    # One hash, whole: every kind it is, and every place it appears
    value: str
    kinds: tuple[HashKind, ...]
    appears: tuple[str, ...]


class Lookup(FrozenModel):
    asked: str
    # One for each hash the text pasted in begins, oldest seen first
    found: tuple[Explained, ...]

    def outcome(self) -> LookupOutcome:
        if not self.asked:
            return LookupOutcome.NOTHING_ASKED
        if not self.found:
            return LookupOutcome.UNKNOWN
        if len(self.found) > 1:
            return LookupOutcome.AMBIGUOUS
        return LookupOutcome.FOUND


def lookup(*, exported: Exported, asked: str) -> Lookup:
    # Pasted in, so the white space around it is no part of it; hashes are
    # written in lower case and a run id in upper, so either is found in either
    text = asked.strip()
    if not text:
        return Lookup(asked=text, found=())
    seen = sightings(exported=exported)
    begun = [each for each in seen if each.value.lower().startswith(text.lower())]
    # A run id can begin another, as sample-run-1 begins sample-run-10, so a
    # whole hash is never taken for a prefix
    whole = [each for each in begun if each.value.lower() == text.lower()]
    return Lookup(asked=text, found=_explained(seen=whole or begun))


def sightings(*, exported: Exported) -> tuple[Sighting, ...]:
    return (
        *_runs(exported=exported),
        *_versions(exported=exported),
        *_inputs(exported=exported),
        *_fetches(exported=exported),
        *_published(exported=exported),
    )


def _explained(*, seen: Sequence[Sighting]) -> tuple[Explained, ...]:
    grouped: dict[str, list[Sighting]] = {}
    for each in seen:
        grouped.setdefault(each.value, []).append(each)
    return tuple(
        Explained(
            value=value,
            kinds=tuple(dict.fromkeys(each.kind for each in found)),
            appears=tuple(dict.fromkeys(each.where for each in found)),
        )
        for value, found in grouped.items()
    )


def _runs(*, exported: Exported) -> Iterator[Sighting]:
    for run in exported.runs:
        commit = f"commit {run.git_sha}"
        if run.git_dirty:
            commit += ", with uncommitted changes"
        yield Sighting(
            value=run.run,
            kind=HashKind.RUN_ID,
            where=(
                f"run {run.run}, started {timestamp(at=run.started_at)}"
                f" at {commit}, {run.outcome}"
            ),
        )
        yield Sighting(
            value=run.git_sha, kind=HashKind.GIT_SHA, where=f"ran run {run.run}"
        )
        if run.image_digest is not None:
            yield from _image(digest=run.image_digest, run=run.run)


def _image(*, digest: str, run: RunId) -> Iterator[Sighting]:
    # A digest is written with its algorithm, sha256:6105..., and a person may
    # paste it whole or the hex alone, as some tools show it
    _, _, hex_digest = digest.partition(":")
    for value in dict.fromkeys([digest, hex_digest]):
        yield Sighting(value=value, kind=HashKind.IMAGE_DIGEST, where=f"ran run {run}")


def _versions(*, exported: Exported) -> Iterator[Sighting]:
    for version in exported.versions:
        built = f"{version.asset} {version.key}, as run {version.run} recorded it"
        yield Sighting(
            value=version.content_hash,
            kind=HashKind.CONTENT_HASH,
            where=f"the content of {built}, {version.status}",
        )
        yield Sighting(
            value=version.data_id,
            kind=HashKind.DATA_ID,
            where=f"the data id of {built}, {version.status}",
        )
        # Each kind of part is named as its part is, with _hash after it
        for part, value in data_id_parts(version=version).items():
            yield Sighting(
                value=value,
                kind=HashKind(f"{part}_hash"),
                where=f"part of the data id of {built}",
            )


def _inputs(*, exported: Exported) -> Iterator[Sighting]:
    # A data id is recorded with its inputs, so each names what read them
    built = {version.data_id: version for version in exported.versions}
    for each in exported.inputs:
        reader = built[each.data_id]
        yield Sighting(
            value=each.input_content_hash,
            kind=_content_kind(asset=each.input_asset),
            where=(
                f"read as {each.input_asset} {each.input_key} to build"
                f" {reader.asset} {reader.key}, data id {each.data_id}"
            ),
        )


def _fetches(*, exported: Exported) -> Iterator[Sighting]:
    for fetch in exported.fetches:
        fetched = f"{fetch.asset} {fetch.key}, fetched in run {fetch.run}"
        yield Sighting(
            value=fetch.content_hash,
            kind=HashKind.RAW_HASH,
            where=f"the bytes of {fetched} from {fetch.final_url}",
        )
        # Raw is named by its bytes alone, so its fetch code is provenance
        yield Sighting(
            value=fetch.code_hash,
            kind=HashKind.CODE_HASH,
            where=f"the fetch code of {fetched}",
        )


def _published(*, exported: Exported) -> Iterator[Sighting]:
    # Every snapshot names every key readers see, so a hash readers have seen
    # for a year is said once, with the runs that published it
    keys: dict[tuple[AssetName, Key, str], list[RunId]] = {}
    assets: dict[tuple[AssetName, str], list[RunId]] = {}
    for run, seen in published_snapshots(entries=exported.snapshot_entries).items():
        for asset, contents in seen.items():
            for key, content in contents.items():
                keys.setdefault((asset, key, content), []).append(run)
            whole = asset_hash(asset=asset, keys=contents)
            assets.setdefault((asset, whole), []).append(run)
    for (asset, key, content), runs in keys.items():
        yield Sighting(
            value=content,
            kind=_content_kind(asset=asset),
            where=f"what readers see of {asset} {key}, {_by(runs=runs)}",
        )
    for (asset, whole), runs in assets.items():
        yield Sighting(
            value=whole,
            kind=HashKind.ASSET_HASH,
            where=f"{asset} as readers see it, {_by(runs=runs)}",
        )


def _content_kind(*, asset: AssetName) -> HashKind:
    return HashKind.RAW_HASH if asset.startswith(RAW_PREFIX) else HashKind.CONTENT_HASH


def _by(*, runs: Sequence[RunId]) -> str:
    if len(runs) == 1:
        return f"published by run {runs[0]}"
    return f"published by {len(runs)} runs, from {runs[0]} to {runs[-1]}"
