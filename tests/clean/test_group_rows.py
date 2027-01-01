import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.error import CleanError
from fryer.clean.group_rows import group_rows
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import GROUP_NAME, GroupRows, group_rows_of
from tests.core.declarations import GROUPED_SPREADSHEET

if TYPE_CHECKING:
    from collections.abc import Sequence


DECLARED = Declaration.model_validate(tomllib.loads(GROUPED_SPREADSHEET))
assert DECLARED.source is not None
TABLE = DECLARED.table
GROUPS = group_rows_of(source=DECLARED.source)
# The table of a column a year as the reader gives it, before its periods are
# read as rows
HEADER = ("Area code", "Area name", "2015", "2016", "Notes")
# A row of it, each cell its text or None
Row = tuple[str | None, str | None, str | None, str | None, str | None]
# Each region's row, then its areas', each region's figures of its own, which
# need not be the sum of its areas'
FIXTURE_REGION: Row = ("E99000010", "Fixture Region", "1250", "1300", None)
OTHER_REGION: Row = ("E99000020", "Other Region", "40", "[x]", "[note 3]")
AREAS: list[Row] = [
    ("E99000001", "Fixtureland", "1200", "1250", "[note 1]"),
    ("E99000002", "Fixture-on-Sea", "[x]", "55", None),
]
OTHER_AREA: Row = ("E99000003", "Fixture Vale", "40", None, "[note 2]")
READ = [FIXTURE_REGION, *AREAS, OTHER_REGION, OTHER_AREA]
# Each row's group, by its region's code
NAMED = ["E99000010"] * 3 + ["E99000020"] * 2


def _raw(*, rows: Sequence[Row]) -> pl.LazyFrame:
    return pl.LazyFrame(
        list(rows), schema=dict.fromkeys(HEADER, pl.String), orient="row"
    )


def _grouped(*, rows: Sequence[Row], named: Sequence[str]) -> pl.DataFrame:
    # The rows, each with its group's name after its cells
    return _raw(rows=rows).with_columns(pl.Series(GROUP_NAME, named)).collect()


def _read(*, rows: Sequence[Row], groups: GroupRows | None) -> pl.DataFrame:
    assert TABLE is not None
    assert groups is not None
    return group_rows(table=TABLE, raw=_raw(rows=rows), groups=groups).collect()


def test_each_row_is_read_with_the_group_the_row_at_or_above_it_leads() -> None:
    # Each group row kept, as a row of its own group, as it carries figures of
    # its own, and named by its cell of the column the source names; the rows
    # keep their order
    assert_frame_equal(
        _read(rows=READ, groups=GROUPS), _grouped(rows=READ, named=NAMED)
    )


def test_a_label_repeated_under_each_group_is_told_apart_by_its_group() -> None:
    # As a table of people by age repeats its age bands under each group of
    # people it counts, each group named by its own row's label
    bands = GroupRows(
        column="area_name",
        labels=("Fixture Region", "Other Region"),
        named_by="area_name",
        members=None,
    )
    again = ("E99000001", "Fixtureland", "8", "9", None)
    rows = [FIXTURE_REGION, AREAS[0], OTHER_REGION, again]

    read = _read(rows=rows, groups=bands)

    assert read[GROUP_NAME].to_list() == ["Fixture Region"] * 2 + ["Other Region"] * 2


def test_one_label_may_lead_each_group_each_named_by_another_column() -> None:
    # As each combined authority's row is told by its kind, one for all of
    # them, and named by its code, so a label again right after itself is in
    # order
    kinds = GroupRows(
        column="area_name",
        labels=("Fixture Region",),
        named_by="area_code",
        members=None,
    )
    second = ("E99000030", "Fixture Region", "7", "8", None)
    rows = [FIXTURE_REGION, *AREAS, second, OTHER_AREA]

    read = _read(rows=rows, groups=kinds)

    assert read[GROUP_NAME].to_list() == ["E99000010"] * 3 + ["E99000030"] * 2


def test_a_group_row_the_source_does_not_name_is_read_in_the_group_above() -> None:
    # As a group a release adds, for the map of the column that tells the
    # group rows to refuse
    added = ("E99000040", "New Region", "5", "6", None)
    rows = [*READ, added]

    assert_frame_equal(
        _read(rows=rows, groups=GROUPS),
        _grouped(rows=rows, named=[*NAMED, "E99000020"]),
    )


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param([FIXTURE_REGION, *AREAS, OTHER_AREA], id="dropped"),
        pytest.param(
            [
                FIXTURE_REGION,
                *AREAS,
                (*OTHER_REGION[:1], "Other Regions", *OTHER_REGION[2:]),
            ],
            id="renamed",
        ),
    ],
)
def test_a_label_no_row_gives_fails_the_build(rows: list[Row]) -> None:
    # As a label declared wrong, or a group row a release drops or renames,
    # whose rows would be read with the group above them; each is named
    with pytest.raises(CleanError) as raised:
        _read(rows=rows, groups=GROUPS)

    assert (
        "params.group_rows names Other Region, which no row of the table gives in"
        " area_name: a group row declared wrong, or one a release dropped or"
        " renamed"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("first", "gives"),
    [
        pytest.param(AREAS[0], "Fixtureland", id="a row of a label"),
        pytest.param(("E99000005", None, "1", "2", None), "nothing", id="an empty one"),
    ],
)
def test_a_row_above_the_first_group_row_fails_the_build(
    first: Row, gives: str
) -> None:
    # As it is of no group
    with pytest.raises(CleanError) as raised:
        _read(rows=[first, *READ], groups=GROUPS)

    assert (
        f"the table's first row gives {gives} in area_name, which is none of the"
        " group rows params.group_rows names, so it is of no group: a row a"
        " release added above the first group row"
    ) in str(raised.value)


def test_group_rows_out_of_their_order_fail_the_build() -> None:
    # As a group row a release moves, though its rows move with it
    rows = [OTHER_REGION, OTHER_AREA, FIXTURE_REGION, *AREAS]

    with pytest.raises(CleanError) as raised:
        _read(rows=rows, groups=GROUPS)

    assert (
        "the table's group rows give Fixture Region after Other Region, where"
        " params.group_rows gives them in the order Fixture Region; Other Region:"
        " a group row a release moved, or added out of place"
    ) in str(raised.value)


def test_a_group_row_that_names_no_group_fails_the_build() -> None:
    # As its rows would be read with none
    unnamed = (None, *OTHER_REGION[1:])

    with pytest.raises(CleanError) as raised:
        _read(rows=[FIXTURE_REGION, *AREAS, unnamed, OTHER_AREA], groups=GROUPS)

    assert (
        "the group row that gives Other Region in area_name gives nothing in"
        " area_code, which names its group, so its rows would be read with no"
        " group"
    ) in str(raised.value)


# The groups as a source that names the rows each group row leads gives
# them: the first region's two areas and the second's one
LEADING = GroupRows(
    column="area_name",
    labels=("Fixture Region", "Other Region"),
    named_by="area_code",
    members={
        "Fixture Region": ("Fixtureland", "Fixture-on-Sea"),
        "Other Region": ("Fixture Vale",),
    },
)


def test_each_row_is_read_with_its_group_where_the_group_leads_its_label() -> None:
    # As the source names them, in any order within the group
    rows = [FIXTURE_REGION, AREAS[1], AREAS[0], OTHER_REGION, OTHER_AREA]

    assert_frame_equal(
        _read(rows=rows, groups=LEADING), _grouped(rows=rows, named=NAMED)
    )


@pytest.mark.parametrize(
    ("rows", "gives", "under"),
    [
        pytest.param(
            [FIXTURE_REGION, AREAS[0], OTHER_REGION, AREAS[1], OTHER_AREA],
            "Fixture-on-Sea",
            "Other Region",
            id="moved to another group",
        ),
        pytest.param(
            [FIXTURE_REGION, *AREAS, OTHER_AREA, OTHER_REGION],
            "Fixture Vale",
            "Fixture Region",
            id="above its own group row",
        ),
        pytest.param(
            [*READ, ("E99000040", "New Region", "5", "6", None)],
            "New Region",
            "Other Region",
            id="a group a release adds",
        ),
        pytest.param(
            [*READ, ("E99000050", None, "5", "6", None)],
            "nothing",
            "Other Region",
            id="an empty label",
        ),
    ],
)
def test_a_row_its_group_does_not_lead_fails_the_build(
    rows: list[Row], gives: str, under: str
) -> None:
    # As a release that moves a row to another group, where no row of its
    # label clashes with it, would have it read with that group unseen
    with pytest.raises(CleanError) as raised:
        _read(rows=rows, groups=LEADING)

    assert (
        f"the row that gives {gives} in area_name is read with the group row"
        f" {under}, whose rows params.group_members gives no such label: a row a"
        " release moved to another group, or added"
    ) in str(raised.value)


def test_a_group_row_the_source_names_no_rows_of_leads_none() -> None:
    # As a group of its own row alone
    alone = GroupRows(
        column="area_name",
        labels=("Fixture Region", "Other Region"),
        named_by="area_code",
        members={"Fixture Region": ("Fixtureland", "Fixture-on-Sea")},
    )

    with pytest.raises(CleanError) as raised:
        _read(rows=READ, groups=alone)

    assert (
        "the row that gives Fixture Vale in area_name is read with the group row"
        " Other Region"
    ) in str(raised.value)


def test_a_header_cell_of_the_name_of_the_column_the_reader_adds_is_refused() -> None:
    # As it would be read into it, then replaced
    assert TABLE is not None
    assert GROUPS is not None
    raw = _raw(rows=READ).rename({"Notes": GROUP_NAME})

    with pytest.raises(CleanError) as raised:
        group_rows(table=TABLE, raw=raw, groups=GROUPS)

    assert (
        "the table's header has a column group_name, the name of the column"
        " params.group_rows adds"
    ) in str(raised.value)


def test_a_group_row_is_told_by_any_name_of_its_column() -> None:
    # As a column a release renames is
    table = Declaration.model_validate(
        tomllib.loads(
            GROUPED_SPREADSHEET.replace(
                'source_name = "Area name"\n',
                'source_name = "Area name"\nalso_named = ["Area"]\n',
                1,
            )
        )
    ).table
    assert table is not None
    assert GROUPS is not None
    renamed = {"Area name": "Area"}
    raw = _raw(rows=READ).rename(renamed)

    read = group_rows(table=table, raw=raw, groups=GROUPS)

    assert_frame_equal(read.collect(), _grouped(rows=READ, named=NAMED).rename(renamed))


@pytest.mark.parametrize("header", ["Area code", "Area name"])
def test_a_column_the_header_lacks_leaves_the_rows_for_the_cleaning(
    header: str,
) -> None:
    # Which refuses it, as it does any declared column missing
    assert TABLE is not None
    assert GROUPS is not None
    raw = _raw(rows=READ).drop(header)

    read = group_rows(table=TABLE, raw=raw, groups=GROUPS)

    assert_frame_equal(read.collect(), raw.collect())
