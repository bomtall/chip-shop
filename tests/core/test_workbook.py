import struct
from unittest import mock

import pytest

from fryer.core.workbook import (
    COMPOUND_FILE,
    WorkbookError,
    WorkbookFormat,
    open_workbook,
    panicked,
)
from fryer.core.xls_records import DIMENSIONS
from tests.core.workbooks import (
    BOOLERR,
    CODEPAGE,
    FORMATS,
    GENERAL_XF,
    LABELSST,
    MERGEDCELLS,
    NUMBER,
    SECTOR,
    Sheet,
    workbook,
    xls,
    zipped,
)

SHEETS = [
    Sheet(name="Cover", cells={"A1": "Synthetic"}),
    Sheet(name="Table 1", cells={}),
]
# An XLS workbook of one sheet, a text, a number, a flag and a merge, to be
# broken a record at a time
BASE = xls(
    sheets=[
        Sheet(
            name="Table 1",
            cells={"A1": "Zq", "B1": 2.5, "C1": True},
            merged=("A2:B2",),
        )
    ]
)
# The records of A1's text, the first of the shared strings, and of B1's
# number and C1's flag, each with its header
TEXT = struct.pack("<2H3HI", LABELSST, 10, 0, 0, GENERAL_XF, 0)
FIGURE = struct.pack("<2H3H", NUMBER, 14, 0, 1, GENERAL_XF)
FLAG = struct.pack("<2H3H2B", BOOLERR, 8, 0, 2, GENERAL_XF, 1, 0)


def _changed(*, old: bytes, new: bytes) -> bytes:
    # BASE with one run of bytes changed for another of the same length, so
    # every record after it stays where it was
    assert BASE.count(old) == 1
    return BASE.replace(old, new)


# BASE's sheet's DIMENSIONS: its first row and column, counted from 0, and
# one past the last of each
BOUNDS = struct.pack("<2H", DIMENSIONS, 14) + struct.pack("<2I3H", 0, 1, 0, 3, 0)


def _chained(*, sector: int, to: int) -> bytes:
    # One sector chained to another in BASE's table of sectors: the one of
    # the table is sector 0, the directory's 1, and the stream's from 2
    data = bytearray(BASE)
    struct.pack_into("<I", data, SECTOR + 4 * sector, to)
    return bytes(data)


def _bounded(*, rows: tuple[int, int], columns: tuple[int, int]) -> bytes:
    # BASE with its sheet's bounds given otherwise, first and one past last
    bounds = struct.pack("<2I3H", *rows, *columns, 0)
    return _changed(old=BOUNDS, new=BOUNDS[:4] + bounds)


@pytest.mark.parametrize("form", FORMATS)
def test_a_workbook_opens_as_what_it_is(form: WorkbookFormat) -> None:
    opened = open_workbook(data=workbook(form=form, sheets=SHEETS))

    assert opened.format == form
    assert opened.reader.sheet_names == ["Cover", "Table 1"]


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"<!doctype html><p>Not found</p>", id="an error page"),
        pytest.param(b"", id="nothing"),
        # A compound file starts with all eight bytes of its signature
        pytest.param(COMPOUND_FILE[:4] + bytes(508), id="half a signature"),
    ],
)
def test_what_is_neither_a_zip_nor_a_compound_file_is_no_workbook(data: bytes) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert (
        "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound file"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "members",
    [
        pytest.param({"data.csv": "id\n1\n"}, id="a zip of a CSV"),
        # An XLSB file keeps its list of sheets as binary
        pytest.param({"xl/workbook.bin": b"\x83\x01\x00"}, id="an XLSB"),
        pytest.param({"mimetype": "application/zip"}, id="a mimetype alone"),
    ],
)
def test_a_zip_of_another_kind_is_no_workbook(members: dict[str, str | bytes]) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=zipped(members=members))

    assert (
        "not an XLSX, ODS or XLS workbook: a zip with neither xl/workbook.xml nor"
        " content.xml and mimetype"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("data", "form"),
    [
        (zipped(members={"xl/workbook.xml": "<workbook"}), "XLSX"),
        (
            zipped(members={"mimetype": "text/plain", "content.xml": "<content/>"}),
            "ODS",
        ),
        # A flag's record holding an error of a code Excel has none of, which
        # xlrd keeps and calamine refuses
        (
            _changed(old=FLAG, new=FLAG[:-2] + struct.pack("<2B", 0x99, 1)),
            "XLS",
        ),
    ],
    ids=["xlsx", "ods", "xls"],
)
def test_a_workbook_fastexcel_cannot_read_is_refused(data: bytes, form: str) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert f"not a readable {form} workbook: calamine error" in str(raised.value)


@pytest.mark.parametrize(
    ("data", "cause"),
    [
        pytest.param(
            _changed(old=TEXT, new=TEXT[:-4] + struct.pack("<I", 9)),
            "IndexError",
            id="a text past the table of strings",
        ),
        pytest.param(
            _changed(old=FIGURE, new=FIGURE[:-2] + struct.pack("<H", 40)),
            "KeyError",
            id="a style it has not read",
        ),
        pytest.param(
            _changed(
                old=struct.pack("<2HH", CODEPAGE, 2, 1200),
                new=struct.pack("<2HH", CODEPAGE, 2, 1999),
            ),
            "LookupError",
            id="a code page it does not know",
        ),
        pytest.param(
            xls(sheets=[Sheet(name="Table 1", cells={"KN1": 1.5})]),
            "AssertionError",
            id="a cell past the 256th column",
        ),
        pytest.param(
            _changed(old=FIGURE, new=struct.pack("<2H", NUMBER, 6) + FIGURE[4:]),
            "error('unpack requires a buffer of 14 bytes')",
            id="a record cut short",
        ),
        # A lone half of a pair of UTF-16 surrogates, in place of A1's Z
        pytest.param(
            _changed(old=b"Z\x00q\x00", new=b"\x00\xd8q\x00"),
            "UnicodeDecodeError",
            id="text that does not decode",
        ),
        pytest.param(
            _chained(sector=len(BASE) // SECTOR - 2, to=2),
            "CompDocError",
            id="a sector chained back",
        ),
        # Which calamine reads round and round until memory runs out
        pytest.param(
            _chained(sector=1, to=1),
            "CompDocError",
            id="the directory chained to itself",
        ),
        pytest.param(COMPOUND_FILE + bytes(504), "CompDocError", id="a header alone"),
        # Which calamine panics on, past every check fastexcel makes
        pytest.param(BASE[:SECTOR], "IndexError", id="cut off after its header"),
    ],
)
def test_an_xls_workbook_xlrd_cannot_read_is_refused(data: bytes, cause: str) -> None:
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert "not a readable XLS workbook, as xlrd reads it" in str(raised.value)
    assert cause in str(raised.value)


def test_an_xls_workbook_fastexcel_panics_on_is_refused() -> None:
    # A merge record counting two merges where it holds one, which xlrd passes
    # over, as it reads no merges, and calamine reads past its end
    data = _changed(
        old=struct.pack("<2HH", MERGEDCELLS, 10, 1),
        new=struct.pack("<2HH", MERGEDCELLS, 10, 2),
    )

    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert "not a readable XLS workbook, as fastexcel panics" in str(raised.value)


def test_an_interrupt_while_fastexcel_reads_is_no_broken_workbook() -> None:
    # Of what is no Exception, only a panic is the file's
    with (
        mock.patch("fastexcel.read_excel", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        open_workbook(data=BASE)


@pytest.mark.parametrize(
    ("data", "bounds"),
    [
        # Which made calamine ask for 343 GB, and end the process
        pytest.param(
            _bounded(rows=(3, 1), columns=(0, 3)),
            "from row 4 to 1 and from column 1 to 3",
            id="its first row after its last",
        ),
        pytest.param(
            _bounded(rows=(0, 1), columns=(4, 3)),
            "from row 1 to 1 and from column 5 to 3",
            id="its first column after its last",
        ),
        pytest.param(
            _bounded(rows=(0, 65_537), columns=(0, 3)),
            "from row 1 to 65537 and from column 1 to 3",
            id="rows past BIFF8's",
        ),
        pytest.param(
            _bounded(rows=(0, 1), columns=(0, 257)),
            "from row 1 to 1 and from column 1 to 257",
            id="columns past BIFF8's",
        ),
    ],
)
def test_an_xls_sheet_bounded_as_no_sheet_is_refused(data: bytes, bounds: str) -> None:
    # xlrd reads no bounds, so reads each file, and it fails here, not in
    # calamine
    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=data)

    assert (
        f"not a readable XLS workbook: the sheet it lists at place 1 bounds its"
        f" cells {bounds}"
    ) in str(raised.value)
    assert "past BIFF8's 65,536 rows and 256 columns" in str(raised.value)


def test_an_xls_sheet_bounded_as_empty_opens() -> None:
    # Its first row and column one past the last, as an empty sheet's are
    opened = open_workbook(data=_bounded(rows=(0, 0), columns=(0, 0)))

    assert opened.format == WorkbookFormat.XLS


def test_an_xls_sheet_whose_records_do_not_read_is_refused() -> None:
    # A second sheet listed as a chart, which xlrd passes over and calamine
    # reads, starting past the stream's end
    data = xls(
        sheets=[
            Sheet(name="Table 1", cells={"A1": 1.5}),
            Sheet(name="Chart", cells={}),
        ]
    )
    name = struct.pack("<2B", 5, 1) + "Chart".encode("utf-16-le")
    assert data.count(name) == 1
    at = data.index(name)
    changed = data[: at - 6] + struct.pack("<I2B", 0x7FFF_FFFF, 0, 2) + data[at:]

    with pytest.raises(WorkbookError) as raised:
        open_workbook(data=changed)

    assert "not a readable XLS workbook, as its records do not read: error(" in str(
        raised.value
    )


def test_a_panic_is_known_by_the_module_pyo3_gives_it_and_its_name() -> None:
    # pyo3's class, which no import reaches, stood for by one made as it is;
    # tests/clean/test_sheet_cells.py makes fastexcel raise the real one
    pyo3 = type("PanicException", (BaseException,), {"__module__": "pyo3_runtime"})

    class PanicException(BaseException):
        # Of its name, but in another module
        pass

    assert panicked(error=pyo3())
    assert not panicked(error=PanicException())
    assert not panicked(error=KeyboardInterrupt())
