from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import IO

# A header row that leaves labels holding commas unquoted, as BIS's debt
# securities statistics leave two of theirs, reads as CSV as more columns than
# its rows have, so no CSV reader tells which field is which. It is read as
# text instead: its first line must be the declared columns' source names,
# in order, joined by commas, exactly as written, and the rows after it are
# read by position as those names. A label changed, quoted, added, dropped or
# moved changes the line, so the file is refused, never read with a field
# under another column's name. Here, not with the reader, so the raw checks
# judge the same line without the build
SEPARATOR = ","
# The longest end a line may have
LINE_END = b"\r\n"


def written_header(*, names: Sequence[str]) -> str:
    return SEPARATOR.join(names)


def starts_with_header(*, stream: IO[bytes], header: str) -> bool:
    # The first line, read a piece no longer than the header and the end of
    # its line at a time, so a member of one long line is never held whole.
    # The stream is left at the start of the next line, so what follows is
    # read as rows, and a long first line is one row, not several
    expected = header.encode("utf-8")
    most = len(expected) + len(LINE_END)
    first = piece = stream.readline(most)
    while len(piece) == most and not piece.endswith(b"\n"):
        piece = stream.readline(most)
    return first.removesuffix(b"\n").removesuffix(b"\r") == expected
