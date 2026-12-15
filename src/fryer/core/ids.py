from typing import Annotated, NewType

from pydantic import AfterValidator, Field

# SHA-256 in lower-case hex: of the bytes for raw, of the rows for a table
ContentHash = NewType("ContentHash", str)
# SHA-256 of what decides a built key's content: code, config, environment, inputs
DataId = NewType("DataId", str)
RunId = NewType("RunId", str)
HEX = frozenset("0123456789abcdef")


def _hex(value: str) -> str:
    # One spelling of each hash, so the same hash always hashes the same
    if not set(value) <= HEX:
        msg = f"{value!r} is not written in lower-case hex"
        raise ValueError(msg)
    return value


# A SHA-256 written in lower-case hex, as every hash here is
Digest = Annotated[str, Field(min_length=64, max_length=64), AfterValidator(_hex)]
