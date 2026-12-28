import csv
import io
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import IO

# What reading bytes as CSV raises: text that is not UTF-8, or not CSV
NOT_CSV = (UnicodeDecodeError, csv.Error)


def rows_of_another_width(*, stream: IO[bytes], fields: int | None) -> int:
    # The rows with other than fields fields, or than the first row's where
    # fields is None. A row at a time, so a file larger than memory is judged;
    # strict, so a quote left open is an error, not a field that runs to the
    # end. A byte order mark is dropped, as the build drops it. The csv
    # module refuses a field over 131072 characters, as long free text or a
    # geometry may be, which the build reads; the limit is the process's, so
    # it is lifted for every reader
    csv.field_size_limit(sys.maxsize)
    text = io.TextIOWrapper(stream, encoding="utf-8-sig", newline="")
    try:
        rows = csv.reader(text, strict=True)
        width = len(next(rows, [])) if fields is None else fields
        return sum(len(row) != width for row in rows)
    finally:
        # The stream is the caller's to close; left attached, the wrapper
        # would close it when collected, and warn that it was never closed
        text.detach()
