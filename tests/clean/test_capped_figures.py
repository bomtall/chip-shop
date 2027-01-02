import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.capped_figures import capped_figures
from fryer.clean.error import CleanError
from fryer.clean.table import clean_table
from fryer.core.declaration import Declaration
from tests.core.declarations import CAPPED_SPREADSHEET

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import Table

# The visits as the reader gives them, each column by its header, a count and
# a share of each text as a test says
SITE, MONTH, VISITS, SHARE = "Site", "Month", "Visits [note 1]", "Share of total"
CAPPED = ("visits", "share")
FLAGS = ("visits_capped", "share_capped")


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _visits(*, columns: Mapping[str, Sequence[str | None]]) -> pl.LazyFrame:
    height = len(next(iter(columns.values())))
    return pl.LazyFrame(
        {
            SITE: [f"Fixture site {row}" for row in range(height)],
            MONTH: ["2024-01-01"] * height,
            **columns,
        },
        schema=dict.fromkeys((SITE, MONTH, *columns), pl.String),
    )


def _capped(
    *, visits: Sequence[str | None], shares: Sequence[str | None]
) -> pl.DataFrame:
    table = _table(text=CAPPED_SPREADSHEET)
    raw = _visits(columns={VISITS: visits, SHARE: shares})
    return capped_figures(table=table, raw=raw, columns=CAPPED).collect()


def test_a_figure_past_its_cap_is_read_as_its_number_the_cap_kept_beside_it() -> None:
    built = _capped(
        visits=["104+", "7", None, "[x]"], shares=["0.5", "52+", "..", None]
    )

    assert built[VISITS].to_list() == ["104", "7", None, "[x]"]
    assert built[SHARE].to_list() == ["0.5", "52", "..", None]
    assert built["visits_capped"].to_list() == ["true", "false", "false", "false"]
    assert built["share_capped"].to_list() == ["false", "true", "false", "false"]


def test_the_table_is_built_with_each_cap_beside_its_figure() -> None:
    # Cast as the columns declare, the flags in their declared places
    table = _table(text=CAPPED_SPREADSHEET)
    raw = capped_figures(
        table=table,
        raw=_visits(columns={VISITS: ["104+", "12"], SHARE: ["0.5", ".."]}),
        columns=CAPPED,
    )

    built = clean_table(table=table, raw=raw, key="all").collect()

    assert built["visits"].to_list() == [104, 12]
    assert built["visits_capped"].to_list() == [True, False]
    assert built["share"].to_list() == [0.5, None]
    assert built["share_capped"].to_list() == [False, False]


def test_a_sheet_that_writes_no_cap_builds_every_flag_false() -> None:
    built = _capped(visits=["1", None], shares=["0.5", "0.25"])

    assert all(built[flag].to_list() == ["false", "false"] for flag in FLAGS)


def test_a_column_the_sheet_lacks_is_flagged_false() -> None:
    # As a key whose file lacks it reads it null
    table = _table(text=CAPPED_SPREADSHEET)

    built = capped_figures(
        table=table, raw=_visits(columns={VISITS: ["104+"]}), columns=CAPPED
    ).collect()

    assert built["visits_capped"].to_list() == ["true"]
    assert built["share_capped"].to_list() == ["false"]


def test_a_null_the_column_declares_is_left_for_the_cast() -> None:
    # Though it ends with the mark
    table = _table(
        text=CAPPED_SPREADSHEET.replace('nulls = ["[x]"]', 'nulls = ["[x]", "n+"]', 1)
    )
    raw = _visits(columns={VISITS: ["n+", "104+"], SHARE: ["0.5", "0.5"]})

    built = capped_figures(table=table, raw=raw, columns=CAPPED).collect()

    assert built[VISITS].to_list() == ["n+", "104"]
    assert built["visits_capped"].to_list() == ["false", "true"]


@pytest.mark.parametrize("written", ["+", "104++", "++"])
def test_a_cell_of_the_mark_alone_or_twice_fails_the_build(written: str) -> None:
    with pytest.raises(CleanError) as raised:
        _capped(visits=["7", written], shares=["0.5", "0.5"])

    assert (
        f"column {VISITS} has {written}, which is no number then the cap's mark, +,"
        " once, as 104+ is, so it is not read as a figure"
    ) in str(raised.value)


def test_a_sheet_with_a_column_of_a_flags_name_fails_the_build() -> None:
    # Which the flag the reader adds would be read in place of
    table = _table(text=CAPPED_SPREADSHEET)
    raw = _visits(columns={VISITS: ["7"], SHARE: ["0.5"], "share_capped": ["yes"]})

    with pytest.raises(CleanError) as raised:
        capped_figures(table=table, raw=raw, columns=CAPPED)

    assert (
        "the sheet has a column share_capped, where params.capped_figures adds one"
        " of that name"
    ) in str(raised.value)
