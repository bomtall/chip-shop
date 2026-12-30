from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.raw_key import RawKey
from fryer.clean.sdmx_grouped import (
    NO_GROUP,
    TWO_ROWS,
    UNSPANNED,
    build_sdmx_grouped,
)
from fryer.core.declaration import DUPLICATE, REPEAT, Column, DType, Source, Table
from tests.core.zips import deflated

if TYPE_CHECKING:
    from pathlib import Path

# One member of SDMX-CSV, as a BIS data set with group rows names it
MEMBER = "WS_EXAMPLE_csv_flat.csv"
SOURCE = Source(
    fetch="sdmx_grouped_zip",
    url="https://data.example.org/static/bulk/WS_EXAMPLE_csv_flat.zip",
    hosts=("data.example.org",),
    terms="Synthetic test data",
    params={"member_prefix": "WS_EXAMPLE_csv_flat", "member_suffix": ".csv"},
)
KEY = "all"
TEXT = Column(dtype=DType.STR)
TABLE = Table(
    primary_key=("freq", "ref_area", "time_period"),
    header_row=True,
    columns={
        "freq": TEXT,
        "ref_area": TEXT,
        "time_period": TEXT,
        "obs_value": Column(dtype=DType.F64, nulls=("NaN",), digits=15),
        "unit_measure": TEXT,
        "obs_status": TEXT,
    },
)
HEADER = "freq,ref_area,time_period,obs_value,unit_measure,obs_status\n"
# A group of Fixtureland's series, which gives their unit
GROUP = ",ZZA,,,Index,\n"
MONTHLY = "M,ZZA,2024-05,101.5,,A\n"
DAILY = "D,ZZA,2024-05-31,NaN,,M\n"


def _built_as(*, table: Table, rows: str, tmp_path: Path) -> pl.DataFrame:
    raw = tmp_path / "archive.zip"
    raw.write_bytes(deflated(members={MEMBER: (HEADER + rows).encode()}))
    into = tmp_path / "members"
    into.mkdir()
    return build_sdmx_grouped(
        table=table, raw=RawKey(path=raw, source=SOURCE, key=KEY, into=into)
    ).collect()


def _built(*, rows: str, tmp_path: Path) -> pl.DataFrame:
    return _built_as(table=TABLE, rows=rows, tmp_path=tmp_path)


def _refusal(*, rows: str, tmp_path: Path) -> str:
    with pytest.raises(pl.exceptions.PolarsError) as raised:
        _built(rows=rows, tmp_path=tmp_path)
    return str(raised.value)


def test_a_group_gives_its_attributes_to_its_series_of_each_frequency(
    tmp_path: Path,
) -> None:
    built = _built(rows=GROUP + MONTHLY + DAILY, tmp_path=tmp_path)

    # The group row itself is no observation, so it is dropped
    assert built.to_dict(as_series=False) == {
        "freq": ["M", "D"],
        "ref_area": ["ZZA", "ZZA"],
        "time_period": ["2024-05", "2024-05-31"],
        "obs_value": [101.5, None],
        "unit_measure": ["Index", "Index"],
        "obs_status": ["A", "M"],
    }


def test_the_observations_are_kept_in_their_order(tmp_path: Path) -> None:
    # Enough of them that polars would otherwise give them in another order
    periods = [f"{1800 + month // 12}-{month % 12 + 1:02}" for month in range(3_000)]
    rows = "".join(f"M,ZZA,{period},101.5,,A\n" for period in reversed(periods))

    built = _built(rows=GROUP + rows, tmp_path=tmp_path)

    assert built["time_period"].to_list() == periods[::-1]


def test_an_observation_given_again_is_numbered_once_its_group_is_carried(
    tmp_path: Path,
) -> None:
    # Numbered among the observations alone, each with its group's attributes
    repeating = Table(
        primary_key=TABLE.primary_key,
        header_row=True,
        repeats_keys=True,
        columns=TABLE.columns,
    )
    rows = GROUP + MONTHLY + GROUP + MONTHLY + "M,ZZA,2024-05,99.5,,A\n"

    built = _built_as(table=repeating, rows=rows, tmp_path=tmp_path)

    assert built.select("obs_value", "unit_measure", REPEAT, DUPLICATE).rows() == [
        (101.5, "Index", 1, False),
        (101.5, "Index", 2, True),
        (99.5, "Index", 3, False),
    ]


def test_a_group_row_written_again_alike_is_one_group(tmp_path: Path) -> None:
    # As a source that writes a group's row once for each series in it does
    built = _built(rows=GROUP + MONTHLY + GROUP + DAILY, tmp_path=tmp_path)

    assert built["unit_measure"].to_list() == ["Index", "Index"]


def test_an_observation_keeps_what_its_group_does_not_give(tmp_path: Path) -> None:
    built = _built(
        rows=",ZZA,,,,\n" + "M,ZZA,2024-05,101.5,Index,A\n", tmp_path=tmp_path
    )

    assert built["unit_measure"].to_list() == ["Index"]


def test_an_observation_and_its_group_may_give_one_value_alike(
    tmp_path: Path,
) -> None:
    built = _built(rows=GROUP + "M,ZZA,2024-05,101.5,Index,A\n", tmp_path=tmp_path)

    assert built["unit_measure"].to_list() == ["Index"]


def test_a_group_row_with_no_observation_is_dropped(tmp_path: Path) -> None:
    # It describes no series the table holds
    built = _built(rows=GROUP + ",ZZB,,,Price,\n" + MONTHLY, tmp_path=tmp_path)

    assert built.select("ref_area", "unit_measure").rows() == [("ZZA", "Index")]


def test_an_observation_missing_its_period_alone_is_kept(tmp_path: Path) -> None:
    # It gives a frequency, so it is no group row; its empty period is the
    # primary key's to fail
    built = _built(rows=GROUP + "M,ZZA,,101.5,,A\n", tmp_path=tmp_path)

    assert built.select("freq", "time_period", "unit_measure").rows() == [
        ("M", None, "Index")
    ]


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param(MONTHLY, id="no group row"),
        pytest.param(",ZZB,,,Index,\n" + MONTHLY, id="another series' group row"),
        # A group row that leaves a dimension empty is a group of nothing
        pytest.param(",,,,Index,\n" + MONTHLY, id="a group row with no area"),
    ],
)
def test_an_observation_without_its_group_fails_the_build(
    rows: str, tmp_path: Path
) -> None:
    assert NO_GROUP in _refusal(rows=rows, tmp_path=tmp_path)


def test_an_observation_and_its_group_giving_two_values_fails_the_build(
    tmp_path: Path,
) -> None:
    refusal = _refusal(rows=GROUP + "M,ZZA,2024-05,101.5,Price,A\n", tmp_path=tmp_path)

    assert "an observation and its group row give unit_measure two values" in refusal


def test_a_group_written_twice_otherwise_fails_the_build(tmp_path: Path) -> None:
    refusal = _refusal(rows=GROUP + ",ZZA,,,Price,\n" + MONTHLY, tmp_path=tmp_path)

    assert TWO_ROWS in refusal


@pytest.mark.parametrize(
    "rows",
    [
        # It would otherwise read as a second row of its group
        pytest.param(GROUP + MONTHLY + ",ZZA,,98.25,,A\n", id="beside its group"),
        # It would otherwise be taken for its group's row and dropped, and its
        # value given to the group's observations that have none
        pytest.param(",ZZA,,5.0,Index,\n" + "M,ZZA,2024-05,NaN,,A\n", id="alone"),
        # Its value is read as null, but it still gives its status
        pytest.param(",ZZA,,NaN,,M\n" + DAILY, id="written NaN"),
    ],
)
def test_an_observation_without_its_frequency_or_period_fails_the_build(
    rows: str, tmp_path: Path
) -> None:
    assert UNSPANNED in _refusal(rows=rows, tmp_path=tmp_path)
