import zipfile
import zlib
from collections import Counter
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.declaration import KEY_FIELD
from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from collections.abc import Iterator

    from fryer.core.declaration import Key, Source, Table

# The parameters http_zip reads: how the names of the members read from a
# key's zip start and end, as in {key}/ and -street.csv
MEMBER_PREFIX = "member_prefix"
MEMBER_SUFFIX = "member_suffix"
# The source names of the two columns the reader adds for a table that declares
# them: the member a row was read from, and the row's number in it, counting
# from 1 after the header, if it has one. A source whose rows have no key of
# their own, as police crime's have none, is keyed by them
MEMBER = "zip_member"
ROW = "zip_row"
ADDED = (MEMBER, ROW)
# Limits on what is read from one zip, so that a zip bomb, or a zip of very
# many small members, cannot fill the disk it is read onto. Far above most
# sources' keys: a month of police crime is 44 members and about 120 MB. The
# largest, BIS's locational banking statistics, is one member of 18.1 GB, so
# the members may hold as much as one download may be, 32 GiB. The 50 GB a
# run checks is free as it starts, unless told otherwise, covers that key's
# build, not one near both limits, whose download, members and table copied
# out may need more. Not read from the policy, which limits the bytes
# fetched, not those a zip unpacks to, and which a build would then reach, so
# its code hash would move with how fetches are paced
MOST_MEMBERS = 1_000
MOST_BYTES = 32 * 2**30
# What the standard library reads with nothing added
METHODS = frozenset({zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED})
# The general purpose flags of a member the standard library does not read:
# encrypted, by the old scheme or the strong one, or compressed as a patch
ENCRYPTED = 0x1
PATCHED = 0x20
STRONGLY_ENCRYPTED = 0x40
CHUNK = 2**20


class MembersError(Exception):
    # A source that does not say which members of its zip are read
    pass


class ZipError(Exception):
    # A zip, or a member of one, that is not read
    pass


# Everything reading a zip raises for bytes that are not a whole, readable zip.
# Damaged or crafted bytes raise more than BadZipFile: a version or flag not
# read a NotImplementedError, a name marked UTF-8 that is not a
# UnicodeDecodeError, and a length or offset out of range a ValueError
UNREADABLE = (
    ZipError,
    zipfile.BadZipFile,
    zlib.error,
    EOFError,
    ValueError,
    NotImplementedError,
    UnicodeDecodeError,
)


class Members(FrozenModel):
    # The members of one key's zip that are read, by how their names start and end
    prefix: str
    suffix: str = Field(min_length=1)


def members_of(*, source: Source, key: Key) -> Members:
    prefix = source.params.get(MEMBER_PREFIX)
    suffix = source.params.get(MEMBER_SUFFIX)
    if not (isinstance(prefix, str) and isinstance(suffix, str) and suffix):
        msg = (
            f"http_zip needs params.{MEMBER_PREFIX} and params.{MEMBER_SUFFIX}, how"
            " the names of the members it reads start and end"
        )
        raise MembersError(msg)
    return Members(
        prefix=prefix.replace(KEY_FIELD, key), suffix=suffix.replace(KEY_FIELD, key)
    )


def positional_names(*, table: Table, key: Key) -> list[str]:
    # The fields of a key's member with no header row, or with one read as
    # written rather than as CSV, which must be these names joined by commas:
    # the declared columns its file has, in the source, by position, but for
    # the two the reader adds. Here, not with the reader, so the raw checks
    # count the same fields, and compare the same header, without the build
    return [
        name for name in table.source_names_in(key=key).values() if name not in ADDED
    ]


def named_members(
    *, archive: zipfile.ZipFile, members: Members
) -> tuple[zipfile.ZipInfo, ...]:
    # The members a key reads from its zip, in name order, once each is judged
    # safe. A member is never written to a path made from its name, but one
    # whose name climbs out of the zip, or that is too big to read, is refused
    # all the same
    named = sorted(
        (
            info
            for info in archive.infolist()
            if info.filename.startswith(members.prefix)
            and info.filename.endswith(members.suffix)
        ),
        key=lambda info: info.filename,
    )
    if not named:
        msg = f"the zip holds no member named {members.prefix}...{members.suffix}"
        raise ZipError(msg)
    # Counted first, so a zip of very many tiny members is refused before
    # anything is done for each of them
    if len(named) > MOST_MEMBERS:
        msg = f"the zip holds {len(named)} members to read, more than {MOST_MEMBERS}"
        raise ZipError(msg)
    # A zip may hold two members of one name, and a reader sees only the last
    counts = Counter(info.filename for info in named)
    repeated = sorted(name for name, count in counts.items() if count > 1)
    if repeated:
        msg = f"the zip holds more than one member named {', '.join(repeated)}"
        raise ZipError(msg)
    for info in named:
        _refuse_member(info=info)
    size = sum(info.file_size for info in named)
    if size > MOST_BYTES:
        msg = f"the members to read are {size} bytes, more than {MOST_BYTES}"
        raise ZipError(msg)
    return tuple(named)


def member_chunks(
    *, archive: zipfile.ZipFile, info: zipfile.ZipInfo
) -> Iterator[bytes]:
    # A piece at a time, so a member larger than memory is read. The standard
    # library gives no more than the size the member declares, which
    # named_members has judged, and checks its CRC once it is all read
    with archive.open(info) as member:
        while chunk := member.read(CHUNK):
            yield chunk


def _refuse_member(*, info: zipfile.ZipInfo) -> None:
    name = info.filename
    parts = name.split("/")
    # A name that starts at the root, climbs out of the zip, or is written with
    # the other separator
    if "\\" in name or any(part in {"", ".", ".."} for part in parts):
        msg = f"the zip holds a member named {name}, which is not a safe name"
        raise ZipError(msg)
    # Seeking there would fail as an OSError from a file, which is not caught
    # as an unreadable zip, as a disk that fails is not one
    if info.header_offset < 0:
        msg = f"the zip's member {name} starts before the zip does"
        raise ZipError(msg)
    if info.flag_bits & (ENCRYPTED | STRONGLY_ENCRYPTED):
        msg = f"the zip's member {name} is encrypted"
        raise ZipError(msg)
    if info.flag_bits & PATCHED:
        msg = f"the zip's member {name} is compressed as a patch"
        raise ZipError(msg)
    if info.compress_type not in METHODS:
        msg = f"the zip's member {name} is compressed by method {info.compress_type}"
        raise ZipError(msg)
