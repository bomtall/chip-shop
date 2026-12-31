from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.clean.unquoted_header import build_unquoted_header
from fryer.core.declaration import REPEAT, Column, DType, Source, Table
from tests.core.zips import deflated

if TYPE_CHECKING:
    from pathlib import Path

# One member of SDMX-CSV whose header leaves a label holding commas unquoted,
# as BIS's debt securities statistics write theirs
MEMBER = "WS_EXAMPLE_csv_flat.csv"
SOURCE = Source(
    fetch="unquoted_header_zip",
    url="https://data.example.org/static/bulk/WS_EXAMPLE_csv_flat.zip",
    hosts=("data.example.org",),
    terms="Synthetic test data",
    params={"member_prefix": "WS_EXAMPLE_csv_flat", "member_suffix": ".csv"},
)
KEY = "all"
TABLE = Table(
    primary_key=("ref_area", "sto", "time_period"),
    header_row=True,
    columns={
        "ref_area": Column(dtype=DType.STR, source_name="REF_AREA:Reference area"),
        "sto": Column(
            dtype=DType.STR,
            source_name="STO:Stocks, Transactions, Other Flows",
            map={"F: Transactions, in assets": "transactions", "LE: Stocks": "stocks"},
        ),
        "time_period": Column(dtype=DType.STR, source_name="TIME_PERIOD:Time period"),
        "obs_value": Column(
            dtype=DType.F64,
            source_name="OBS_VALUE:Observation value",
            nulls=("NaN",),
            digits=15,
        ),
        "comment": Column(dtype=DType.STR, source_name="COMMENT_TS:Series comment"),
    },
)
# As BIS writes it: the label holding commas unquoted in the header, though a
# field holding them is quoted in a row
HEADER = (
    "REF_AREA:Reference area,STO:Stocks, Transactions, Other Flows,"
    "TIME_PERIOD:Time period,OBS_VALUE:Observation value,COMMENT_TS:Series comment\n"
)
ROWS = (
    '"ZZA: Fixtureland, the ""Outer""","F: Transactions, in assets",2024-Q1,-12.5,\n'
    'ZZB: Fixture République,LE: Stocks,2024,NaN,"Fixture note, revised"\n'
)


def _built_as(*, table: Table, text: str, tmp_path: Path) -> pl.DataFrame:
    raw = tmp_path / "archive.zip"
    raw.write_bytes(deflated(members={MEMBER: text.encode()}))
    into = tmp_path / "members"
    into.mkdir()
    return build_unquoted_header(
        table=table, raw=RawKey(path=raw, source=SOURCE, key=KEY, into=into)
    ).collect()


def _built(*, text: str, tmp_path: Path) -> pl.DataFrame:
    return _built_as(table=TABLE, text=text, tmp_path=tmp_path)


def test_a_member_that_repeats_a_key_has_its_rows_numbered(tmp_path: Path) -> None:
    # Once read as any zip's members are, so whatever reads them
    repeating = Table(
        primary_key=TABLE.primary_key,
        header_row=True,
        repeats_keys=True,
        columns=TABLE.columns,
    )
    again = "ZZB: Fixture République,LE: Stocks,2024,1.5,\n"

    built = _built_as(table=repeating, text=HEADER + ROWS + again, tmp_path=tmp_path)

    assert built.select("obs_value", REPEAT).rows() == [(-12.5, 1), (None, 1), (1.5, 2)]


@pytest.mark.parametrize("end", ["\n", "\r\n"], ids=["LF", "CRLF"])
def test_a_header_leaving_commas_unquoted_is_read_by_its_declared_names(
    tmp_path: Path, end: str
) -> None:
    # Each line ended alike, so a row whose last field is empty reads it as a
    # null, not as the return before its line feed
    built = _built(text=(HEADER + ROWS).replace("\n", end), tmp_path=tmp_path)

    # Each field under its own column, though the header reads as CSV as seven
    assert built.to_dict(as_series=False) == {
        "ref_area": ['ZZA: Fixtureland, the "Outer"', "ZZB: Fixture République"],
        "sto": ["transactions", "stocks"],
        "time_period": ["2024-Q1", "2024"],
        "obs_value": [-12.5, None],
        "comment": [None, "Fixture note, revised"],
    }


@pytest.mark.parametrize(
    "header",
    [
        pytest.param(
            HEADER.replace(
                "STO:Stocks, Transactions, Other Flows",
                '"STO:Stocks, Transactions, Other Flows"',
            ),
            id="the label quoted",
        ),
        pytest.param(
            HEADER.replace("Time period", "Time period or range"),
            id="a label changed",
        ),
        pytest.param(
            HEADER.replace(
                "TIME_PERIOD:Time period,OBS_VALUE:Observation value",
                "OBS_VALUE:Observation value,TIME_PERIOD:Time period",
            ),
            id="two columns in each other's place",
        ),
        pytest.param(
            HEADER.replace("\n", ",OBS_NOTE:Observation note\n"), id="a column added"
        ),
    ],
)
def test_a_header_written_otherwise_is_refused_before_a_row_is_read(
    tmp_path: Path, header: str
) -> None:
    with pytest.raises(CleanError) as raised:
        _built(text=header + ROWS, tmp_path=tmp_path)

    assert (
        f"{MEMBER} starts with another header than its declared columns' source"
        " names joined by commas, as written"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("rows", "found"),
    [
        pytest.param(
            "ZZA,LE: Stocks,2024,1.5,,extra\n",
            "CSV file contained column names not specified in schema",
            id="the first row",
        ),
        pytest.param(
            ROWS + "ZZA,LE: Stocks,2025,1.5,,extra\n",
            "found more fields than defined in 'Schema'",
            id="a later row",
        ),
    ],
)
def test_a_row_with_more_fields_than_the_header_names_fails_the_build(
    tmp_path: Path, rows: str, found: str
) -> None:
    with pytest.raises(pl.exceptions.PolarsError) as raised:
        _built(text=HEADER + rows, tmp_path=tmp_path)

    assert found in str(raised.value)


def test_a_short_row_is_padded_with_nulls_for_the_raw_checks_to_catch(
    tmp_path: Path,
) -> None:
    built = _built(text=HEADER + "ZZA,LE: Stocks,2024\n", tmp_path=tmp_path)

    assert built.row(0) == ("ZZA", "stocks", "2024", None, None)
