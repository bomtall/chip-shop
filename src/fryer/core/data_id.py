import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.core.ids import DataId, Digest

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from pydantic.main import IncEx

    from fryer.core.declaration import AssetName, Column, Declaration, Key
    from fryer.core.ids import ContentHash

# Fields that cannot change what a key contains, so changing one rebuilds nothing.
# Validators and their thresholds are among them, so tuning a threshold does not
# send every key back through promotion
LEFT_OUT = frozenset({"description", "licence", "attribution", "display", "verify"})
LEFT_OUT_OF_TABLE = frozenset({"suites", "validators"})
# Another name a column may have only lets a file headed so build, as a
# release that renames it is, so naming one rebuilds no release already read
LEFT_OUT_OF_COLUMNS = frozenset({"bounds", "also_named"})
# The keys whose files have a column, and how some keys' files write it, are
# hashed only where declared, so a column that says neither keeps the hash it
# had before either could be declared. Each does decide what a key holds:
# narrowed past a key built while the column was open, a range nulls a column
# that key's file has, so the key must be rebuilt, and refused, rather than
# keep values its declaration denies, and a format read otherwise reads
# another date or none
BY_KEY = ("first_key", "last_key", "absent_from", "time_format_in")
# Whether a source repeats keys is hashed only where set, so a table whose
# source repeats none keeps the hash it had before the setting
REPEATS_KEYS = "repeats_keys"
# What only paces, permits or refuses a fetch: whatever it lets through is
# raw bytes, which a key's inputs hash already follows, so tuning one, such as
# a source's interval, rebuilds no key. What chooses what is fetched, such as
# the url or the names a listing's files have, stays in
LEFT_OUT_OF_SOURCE = frozenset(
    {"max_shrink", "interval", "terms", "obey_robots", "hosts"}
)
LEFT_OUT_OF_LISTING = frozenset({"media_type"})


class DataIdParts(FrozenModel):
    # Kept apart in the ledger, so the console can say which one changed
    code_hash: Digest
    config_hash: Digest
    environment_hash: Digest
    inputs_hash: Digest


class DataIdError(Exception):
    pass


def data_id(*, parts: DataIdParts) -> DataId:
    return DataId(_hash_json(value=parts.model_dump()))


def config_hash(*, declaration: Declaration) -> str:
    exclude: IncEx = {
        **dict.fromkeys(LEFT_OUT, True),
        "source": set(LEFT_OUT_OF_SOURCE),
        "keys": {"listing": set(LEFT_OUT_OF_LISTING)},
        "table": {
            **dict.fromkeys((*LEFT_OUT_OF_TABLE, REPEATS_KEYS), True),
            "columns": {"__all__": {*LEFT_OUT_OF_COLUMNS, *BY_KEY}},
        },
    }
    config = declaration.model_dump(mode="json", exclude=exclude)
    if declaration.table is not None:
        declared = declaration.table.columns
        # A file without a header row is read by position, so the order of the
        # columns is content; a list keeps it where sorting the keys would not
        config["table"]["columns"] = [
            [name, {**column, **_by_key(column=declared[name])}]
            for name, column in config["table"]["columns"].items()
        ]
        if declaration.table.repeats_keys:
            config["table"][REPEATS_KEYS] = True
    return _hash_json(value=config)


def _by_key(*, column: Column) -> dict[str, object]:
    given = column.model_dump(mode="json", include=set(BY_KEY))
    return {field: value for field, value in given.items() if value}


def environment_hash(*, export: str, python: str) -> str:
    return _hash_json(value={"export": export, "python": python})


_LOCK_SETTINGS = frozenset({"UV_LOCKED", "UV_FROZEN"})


def locked_export(*, project: Path) -> str:
    # The runtime packages, pinned with their hashes; dev and test tools are left
    # out, so a ruff upgrade changes nothing. No header, which names the command
    uv = shutil.which("uv")
    if uv is None:
        msg = "uv is not on PATH, so the locked packages cannot be listed"
        raise DataIdError(msg)
    try:
        return subprocess.run(  # noqa: S603 - a fixed command, with no input from outside
            [uv, "export", "--frozen", "--no-dev", "--hashes", "--no-header"],
            cwd=project,
            # --frozen says how to read the lock; a caller's own setting, such as
            # CI's UV_LOCKED, only adds a warning that uv ignores it
            env={
                name: value
                for name, value in os.environ.items()
                if name not in _LOCK_SETTINGS
            },
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    except subprocess.CalledProcessError as error:
        # Such as a lock out of date, or another uv than the one required
        msg = f"uv export failed in {project}: {error.stderr.strip()}"
        raise DataIdError(msg) from error


def interpreter() -> str:
    # The lock is the same everywhere, but the wheels it installs, and so the
    # native code that runs, differ by platform and by a free-threaded build
    return (
        f"{sys.implementation.name} {platform.python_version()}{sys.abiflags}"
        f" {platform.system()} {platform.machine()}"
    )


def inputs_hash(*, inputs: Mapping[AssetName, Mapping[Key, ContentHash]]) -> str:
    # By the content of each input, not its data id, so an input rebuilt to the
    # same data changes nothing downstream
    return _hash_json(
        value=sorted(
            [asset, key, content]
            for asset, keys in inputs.items()
            for key, content in keys.items()
        )
    )


def _hash_json(*, value: object) -> str:
    # One canonical text: sorted keys, no spaces, so equal values hash equally
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()
