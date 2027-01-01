import struct

from fryer.core.xls_records import BOF, DIMENSIONS, EOF, sheet_records
from tests.core.workbooks import NUMBER


def _record(*, kind: int, body: bytes) -> bytes:
    return struct.pack("<2H", kind, len(body)) + body


def test_a_sheets_records_pass_over_a_chart_drawn_on_it() -> None:
    # As calamine reads them: a record before the sheet's BOF is its own, a
    # chart's substream, a BOF to an EOF with another within it, is passed
    # over, and the sheet's records after it are read to its own EOF
    stream = b"".join(
        _record(kind=kind, body=body)
        for kind, body in [
            (NUMBER, b"before"),
            (BOF, b"sheet"),
            (DIMENSIONS, b"sheet's"),
            (BOF, b"chart"),
            (DIMENSIONS, b"chart's"),
            (BOF, b"within"),
            (EOF, b""),
            (EOF, b""),
            (NUMBER, b"after"),
            (EOF, b""),
            (NUMBER, b"next sheet's"),
        ]
    )

    read = [
        (record.kind, record.body) for record in sheet_records(stream=stream, start=0)
    ]

    assert read == [
        (NUMBER, b"before"),
        (BOF, b"sheet"),
        (DIMENSIONS, b"sheet's"),
        (NUMBER, b"after"),
    ]
