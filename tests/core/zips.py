import io
import zipfile
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

# Synthetic members, as a month of police crime names them
STREET = "2024-05/2024-05-example-street.csv"
OTHER_STREET = "2024-05/2024-05-sample-street.csv"
OUTCOMES = "2024-05/2024-05-example-outcomes.csv"
ROWS = b"id,place\r\n1,Example Street\r\n2,Sample Road\r\n"
WHEN = (2000, 1, 1, 0, 0, 0)
# The general purpose flag that marks a member's name as UTF-8
UTF_8 = 0x800


def zip_of(*, members: Mapping[str, bytes], method: int) -> bytes:
    # Written by name, as given, so a test can write a name no folder could hold
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, data in members.items():
            info = zipfile.ZipInfo(name, date_time=WHEN)
            info.compress_type = method
            archive.writestr(info, data)
    return buffer.getvalue()


def deflated(*, members: Mapping[str, bytes]) -> bytes:
    return zip_of(members=members, method=zipfile.ZIP_DEFLATED)


def opened(*, data: bytes) -> zipfile.ZipFile:
    return zipfile.ZipFile(io.BytesIO(data))


def flagged(*, data: bytes, flag: int) -> bytes:
    # A general purpose flag set on the first member, in the central directory,
    # which is what is read
    changed = bytearray(data)
    at = changed.index(b"PK\x01\x02") + 8
    flags = int.from_bytes(changed[at : at + 2], "little") | flag
    changed[at : at + 2] = flags.to_bytes(2, "little")
    return bytes(changed)


def too_new(*, data: bytes) -> bytes:
    # The first member marked as needing a version of zip the standard library
    # does not read
    changed = bytearray(data)
    changed[changed.index(b"PK\x01\x02") + 6] = 82
    return bytes(changed)


def misplaced(*, data: bytes) -> bytes:
    # The central directory said to start further in than it does, which puts
    # each member before the start of the file
    changed = bytearray(data)
    at = changed.index(b"PK\x05\x06") + 16
    offset = int.from_bytes(changed[at : at + 4], "little") + 1_000
    changed[at : at + 4] = offset.to_bytes(4, "little")
    return bytes(changed)


def misnamed(*, data: bytes) -> bytes:
    # The first member's name marked as UTF-8, with a byte in it that is not
    changed = bytearray(flagged(data=data, flag=UTF_8))
    name = changed.index(b"PK\x01\x02") + 46
    changed[name] = 0xFF
    return bytes(changed)
