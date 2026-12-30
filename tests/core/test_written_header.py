import io

import pytest

from fryer.core.written_header import starts_with_header, written_header

# Labels as BIS writes them, one holding commas, one a letter beyond ASCII
NAMES = ("STRUCTURE", "STO:Stocks, Transactions, Other Flows", "REF_AREA:Réserve")
HEADER = written_header(names=NAMES)
ROW = b'dataflow,"F: Transactions, in assets",ZZA\n'


def test_a_header_as_written_is_the_names_joined_by_commas_unquoted() -> None:
    assert HEADER == "STRUCTURE,STO:Stocks, Transactions, Other Flows,REF_AREA:Réserve"


@pytest.mark.parametrize("end", [b"\n", b"\r\n"], ids=["LF", "CRLF"])
def test_a_member_that_starts_with_the_header_is_left_at_its_first_row(
    end: bytes,
) -> None:
    stream = io.BytesIO(HEADER.encode() + end + ROW)

    assert starts_with_header(stream=stream, header=HEADER)
    assert stream.read() == ROW


def test_a_member_of_the_header_alone_starts_with_it() -> None:
    assert starts_with_header(stream=io.BytesIO(HEADER.encode()), header=HEADER)


@pytest.mark.parametrize(
    "line",
    [
        pytest.param(
            'STRUCTURE,"STO:Stocks, Transactions, Other Flows",REF_AREA:Réserve',
            id="a label quoted",
        ),
        pytest.param(
            "STRUCTURE,STO:Stocks, Transactions,REF_AREA:Réserve", id="a label changed"
        ),
        pytest.param(f"{HEADER},OBS_NOTE:Note", id="a column added"),
        pytest.param("STRUCTURE,STO:Stocks, Transactions, Other Flows", id="dropped"),
        pytest.param(
            "STO:Stocks, Transactions, Other Flows,STRUCTURE,REF_AREA:Réserve",
            id="two columns moved",
        ),
        pytest.param(f"\ufeff{HEADER}", id="a byte order mark"),
        pytest.param("", id="an empty member"),
    ],
)
def test_a_member_that_starts_with_another_line_does_not(line: str) -> None:
    stream = io.BytesIO(line.encode() + b"\n" + ROW)

    assert not starts_with_header(stream=stream, header=HEADER)


@pytest.mark.parametrize(
    "line",
    [
        pytest.param(HEADER.encode() + b"," * 100_000 + b"\n", id="far longer"),
        pytest.param(HEADER.encode() + b",\r\n", id="a field longer"),
        pytest.param(HEADER.encode() + b"\r,\n", id="a return within it"),
    ],
)
def test_a_first_line_longer_than_the_header_is_read_to_its_end(line: bytes) -> None:
    # A piece at a time, so what follows it is read as the rows it is
    stream = io.BytesIO(line + ROW)

    assert not starts_with_header(stream=stream, header=HEADER)
    assert stream.read() == ROW
