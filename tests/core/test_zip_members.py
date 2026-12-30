import zipfile

import pytest

from fryer.core import zip_members
from fryer.core.declaration import Column, DType, Source, Table
from fryer.core.zip_members import (
    Members,
    MembersError,
    ZipError,
    member_chunks,
    members_of,
    named_members,
    positional_names,
)
from tests.core.zips import (
    OTHER_STREET,
    OUTCOMES,
    ROWS,
    STREET,
    deflated,
    flagged,
    opened,
    zip_of,
)

STREETS = Members(prefix="2024-05/", suffix="-street.csv")


def _source(*, params: dict[str, str | int | float | bool]) -> Source:
    return Source(
        fetch="http_zip",
        url="https://data.example.org/archive/{key}.zip",
        hosts=("data.example.org",),
        terms="Synthetic test data",
        params=params,
    )


def _refusal(*, data: bytes, members: Members) -> str:
    with pytest.raises(ZipError) as raised:
        named_members(archive=opened(data=data), members=members)
    return str(raised.value)


def test_the_key_goes_into_the_names_of_the_members() -> None:
    source = _source(
        params={"member_prefix": "{key}/", "member_suffix": "-{key}-street.csv"}
    )

    assert members_of(source=source, key="2024-05") == Members(
        prefix="2024-05/", suffix="-2024-05-street.csv"
    )


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({}, id="neither"),
        pytest.param({"member_prefix": "{key}/"}, id="no suffix"),
        pytest.param({"member_suffix": ".csv"}, id="no prefix"),
        pytest.param({"member_prefix": "", "member_suffix": ""}, id="an empty suffix"),
        pytest.param({"member_prefix": 1, "member_suffix": ".csv"}, id="not text"),
    ],
)
def test_a_source_that_names_no_members_is_refused(
    params: dict[str, str | int | float | bool],
) -> None:
    with pytest.raises(MembersError) as raised:
        members_of(source=_source(params=params), key="2024-05")

    assert "http_zip needs params.member_prefix and params.member_suffix" in str(
        raised.value
    )


def test_the_members_named_are_given_in_name_order() -> None:
    data = deflated(
        members={
            OTHER_STREET: ROWS,
            OUTCOMES: ROWS,
            STREET: ROWS,
            "2024-04/x.csv": ROWS,
        }
    )

    named = named_members(archive=opened(data=data), members=STREETS)

    assert [info.filename for info in named] == [STREET, OTHER_STREET]


def test_a_zip_without_a_member_named_is_refused() -> None:
    refusal = _refusal(data=deflated(members={OUTCOMES: ROWS}), members=STREETS)

    assert "the zip holds no member named 2024-05/...-street.csv" in refusal


def test_a_name_held_twice_is_refused() -> None:
    # Written under two names of one length, then renamed in place, as the
    # standard library warns against writing one name twice
    twin = STREET.replace("example", "examplf")
    data = deflated(members={STREET: ROWS, twin: b"other"})
    data = data.replace(twin.encode(), STREET.encode())

    refusal = _refusal(data=data, members=STREETS)

    assert f"more than one member named {STREET}" in refusal


@pytest.mark.parametrize(
    "name",
    [
        pytest.param("/2024-05/root-street.csv", id="from the root"),
        pytest.param("2024-05/../../climbing-street.csv", id="climbing out"),
        pytest.param("2024-05/./here-street.csv", id="a dot"),
        pytest.param("2024-05//doubled-street.csv", id="an empty part"),
        pytest.param("2024-05/..\\..\\back-street.csv", id="backslashes"),
    ],
)
def test_a_member_whose_name_is_not_safe_is_refused(name: str) -> None:
    data = deflated(members={STREET: ROWS, name: ROWS})

    refusal = _refusal(data=data, members=Members(prefix="", suffix="-street.csv"))

    assert f"a member named {name}, which is not a safe name" in refusal


@pytest.mark.parametrize(
    ("flag", "found"),
    [
        pytest.param(0x1, "is encrypted", id="encrypted"),
        pytest.param(0x40, "is encrypted", id="strongly encrypted"),
        pytest.param(0x20, "is compressed as a patch", id="a patch"),
    ],
)
def test_a_member_the_standard_library_does_not_read_is_refused(
    flag: int, found: str
) -> None:
    data = flagged(data=deflated(members={STREET: ROWS}), flag=flag)

    refusal = _refusal(data=data, members=STREETS)

    assert f"the zip's member {STREET} {found}" in refusal


def test_a_member_compressed_another_way_is_refused() -> None:
    data = zip_of(members={STREET: ROWS}, method=zipfile.ZIP_BZIP2)

    refusal = _refusal(data=data, members=STREETS)

    assert f"the zip's member {STREET} is compressed by method 12" in refusal


def test_too_many_members_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(zip_members, "MOST_MEMBERS", 1)
    data = deflated(members={STREET: ROWS, OTHER_STREET: ROWS})

    refusal = _refusal(data=data, members=STREETS)

    assert "the zip holds 2 members to read, more than 1" in refusal


def test_too_many_members_are_refused_before_each_is_judged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # So a zip of very many tiny members costs no more than counting them
    monkeypatch.setattr(zip_members, "MOST_MEMBERS", 1)
    data = deflated(members={STREET: ROWS, "2024-05/../up-street.csv": ROWS})

    refusal = _refusal(data=data, members=STREETS)

    assert "the zip holds 2 members to read, more than 1" in refusal


def test_members_too_big_to_read_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    # Judged by the sizes the zip declares, before a byte is read, so a small
    # zip that would unpack to fill a disk is refused
    monkeypatch.setattr(zip_members, "MOST_BYTES", 2 * len(ROWS) - 1)
    data = deflated(members={STREET: ROWS, OTHER_STREET: ROWS})

    refusal = _refusal(data=data, members=STREETS)

    assert f"the members to read are {2 * len(ROWS)} bytes" in refusal


def _declaring(*, size: int) -> zipfile.ZipFile:
    # Judged by the size the zip declares, so declaring it is enough
    archive = opened(data=deflated(members={STREET: ROWS}))
    (info,) = archive.infolist()
    info.file_size = size
    return archive


@pytest.mark.parametrize(
    "size",
    [
        # As BIS's locational banking statistics declare their one member
        pytest.param(18_092_298_665, id="18 GB"),
        pytest.param(32 * 2**30, id="32 GiB"),
    ],
)
def test_members_of_up_to_32_gib_are_read(size: int) -> None:
    archive = _declaring(size=size)

    assert named_members(archive=archive, members=STREETS) == tuple(archive.infolist())


def test_members_of_more_than_32_gib_are_refused() -> None:
    archive = _declaring(size=32 * 2**30 + 1)

    with pytest.raises(ZipError) as raised:
        named_members(archive=archive, members=STREETS)

    assert f"the members to read are {32 * 2**30 + 1} bytes" in str(raised.value)


def test_a_member_is_read_whole_in_pieces(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(zip_members, "CHUNK", 4)
    archive = opened(data=deflated(members={STREET: ROWS}))
    (info,) = named_members(archive=archive, members=STREETS)

    chunks = list(member_chunks(archive=archive, info=info))

    assert b"".join(chunks) == ROWS
    assert len(chunks) > 1


def test_positional_names_leave_out_what_the_reader_adds() -> None:
    table = Table(
        primary_key=("id",),
        header_row=False,
        columns={
            "id": Column(dtype=DType.STR),
            "member": Column(dtype=DType.STR, source_name="zip_member"),
            "place": Column(dtype=DType.STR),
            "row": Column(dtype=DType.STR, source_name="zip_row"),
        },
    )

    assert positional_names(table=table, key="2024") == ["id", "place"]


def test_positional_names_leave_out_what_a_key_does_not_have() -> None:
    table = Table(
        primary_key=("id",),
        header_row=False,
        columns={
            "id": Column(dtype=DType.STR),
            "old": Column(dtype=DType.STR, last_key="2023"),
            "place": Column(dtype=DType.STR),
            "new": Column(dtype=DType.STR, source_name="added", first_key="2024"),
        },
    )

    assert positional_names(table=table, key="2023") == ["id", "old", "place"]
    assert positional_names(table=table, key="2024") == ["id", "place", "added"]
