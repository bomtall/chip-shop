from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar

import pytest
from pydantic import Field

from fryer.core.declaration import Source
from fryer.fetch.errors import FetchError
from fryer.fetch.named_file import Wanted, WantedTable, chosen, wanted_of
from tests.core.declarations import (
    AFTER,
    BEFORE,
    ELSEWHERE,
    GROUPS,
    KEYLESS,
    MEMBERS,
    MONTHS,
    SUBTOTALS,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

PREFIX, SUFFIX = "synthetic_use_", ".csv"
PARAMS = {
    "media_type": "text/csv",
    "filename_prefix": PREFIX,
    "filename_suffix": SUFFIX,
}
WANTED = Wanted.model_validate(PARAMS)
PAGE = "https://www.example.org/synthetic-use"


@dataclass(frozen=True, kw_only=True)
class File:
    # Anything offered under a filename will do
    filename: str
    url: str


def _file(*, name: str) -> File:
    return File(filename=name, url=f"https://files.example.org/{name}")


def _source(*, fetch: str, params: Mapping[str, str | int | bool]) -> Source:
    return Source(
        fetch=fetch,
        url=PAGE,
        hosts=("www.example.org",),
        terms="Synthetic test data",
        params=dict(params),
    )


def test_the_one_file_so_named_is_chosen_whatever_else_is_offered() -> None:
    one = _file(name=f"{PREFIX}2026.csv")
    offered = [_file(name="synthetic_other_2026.csv"), one]

    assert chosen(offered=offered, wanted=WANTED, holder=PAGE, verb="attaches") == one


@pytest.mark.parametrize(
    ("offered", "named"),
    [
        pytest.param([_file(name="synthetic_other.csv")], "synthetic_other.csv"),
        pytest.param([], "none", id="nothing offered"),
    ],
)
def test_none_so_named_is_refused_naming_what_is_offered(
    offered: list[File], named: str
) -> None:
    with pytest.raises(FetchError) as raised:
        chosen(offered=offered, wanted=WANTED, holder=PAGE, verb="holds")

    assert (
        f"{PAGE} holds no file named {PREFIX}...{SUFFIX}; the files it holds: {named}"
    ) in str(raised.value)


def test_more_than_one_so_named_is_refused_naming_them() -> None:
    offered = [_file(name=f"{PREFIX}2025.csv"), _file(name=f"{PREFIX}2026.csv")]

    with pytest.raises(FetchError) as raised:
        chosen(offered=offered, wanted=WANTED, holder=PAGE, verb="attaches")

    assert (
        f"{PAGE} attaches 2 files named {PREFIX}...{SUFFIX}, so which one a key reads"
        f" is not known: {PREFIX}2025.csv, {PREFIX}2026.csv"
    ) in str(raised.value)


def test_a_source_is_read_by_the_model_its_pattern_names() -> None:
    params = {**PARAMS, "sheet": "Table_1", "header": "A5"}

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert (wanted.prefix, wanted.sheet, wanted.header) == (PREFIX, "Table_1", "A5")
    # Left out, as for a table laid out as it is read
    assert wanted.period_columns is False


def test_a_table_of_period_columns_is_read_beside_where_the_table_is() -> None:
    # Which the build reads, to read the table long, and the fetch passes over,
    # with the unit its periods' header cells give, where the source says
    params = {
        **PARAMS,
        "sheet": "Table_1",
        "header": "A5",
        "period_columns": True,
        "period_unit": "£ million",
    }

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert (wanted.sheet, wanted.period_columns) == ("Table_1", True)
    assert wanted.period_unit == "£ million"


def test_a_row_of_units_is_read_beside_where_the_table_is() -> None:
    # Which the build reads, to name each column by its unit too, and the
    # fetch passes over
    params = {**PARAMS, "sheet": "Table 1", "header": "A4", "units_row": True}

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert (wanted.sheet, wanted.units_row) == ("Table 1", True)


def test_period_columns_that_are_no_flag_are_refused() -> None:
    params = {**PARAMS, "sheet": "Table_1", "header": "A5", "period_columns": "true"}

    with pytest.raises(FetchError) as raised:
        wanted_of(source=_source(fetch="ons_dataset", params=params), model=WantedTable)

    message = str(raised.value)
    assert (
        "and no others but params.units_row, params.first_row,"
        " params.period_columns,"
        " params.period_unit, params.title, params.footer, params.period_cells,"
        " params.rolling_periods, params.keyless_rows, params.keyless_subtotals,"
        " params.figure_commas, params.revision_marks, params.after_periods,"
        " params.before_periods, params.rows_elsewhere, params.rows_elsewhere_by,"
        " params.month_periods,"
        " params.group_rows, params.group_rows_by, params.group_named_by and"
        " params.group_members, which may be left out"
    ) in message
    assert "whether its periods are columns, each true or false" in message


def test_a_source_may_say_how_its_files_table_is_read() -> None:
    # Its sheet's title, the line below its rows, its column of periods, its
    # rows with no key that carry nothing, its subtotals with no key, how
    # each column after its periods starts and each before them reads, which
    # of its rows another declaration reads, how a period of a second kind is
    # headed, which of its rows lead a group and which rows each leads, which
    # the build reads and the fetch does not
    params = {
        **PARAMS,
        "sheet": "1",
        "header": "A3",
        "title": "Synthetic prices",
        "footer": "Source: ",
        "period_cells": "month",
        "keyless_rows": KEYLESS,
        "keyless_subtotals": SUBTOTALS,
        "after_periods": AFTER,
        "before_periods": BEFORE,
        "rows_elsewhere_by": "area_name",
        "rows_elsewhere": ELSEWHERE,
        "month_periods": MONTHS,
        "group_rows_by": "area_name",
        "group_rows": GROUPS,
        "group_named_by": "area_code",
        "group_members": MEMBERS,
    }

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert (wanted.title, wanted.footer) == ("Synthetic prices", "Source: ")
    assert (wanted.period_cells, wanted.keyless_rows) == ("month", KEYLESS)
    assert wanted.keyless_subtotals == SUBTOTALS
    assert (wanted.after_periods, wanted.month_periods) == (AFTER, MONTHS)
    assert wanted.before_periods == BEFORE
    assert (wanted.rows_elsewhere, wanted.rows_elsewhere_by) == (
        ELSEWHERE,
        "area_name",
    )
    assert (wanted.group_rows, wanted.group_rows_by, wanted.group_named_by) == (
        GROUPS,
        "area_name",
        "area_code",
    )
    assert wanted.group_members == MEMBERS


def test_a_source_may_say_where_its_rows_start_and_its_three_months_running() -> None:
    # Below a blank row under the header, and a column of periods of three
    # months running, which the build reads and the fetch does not
    params = {**PARAMS, "sheet": "People", "header": "A8"}

    wanted = wanted_of(
        source=_source(
            fetch="ons_dataset",
            params={**params, "first_row": 10, "rolling_periods": "period"},
        ),
        model=WantedTable,
    )

    assert (wanted.first_row, wanted.rolling_periods) == (10, "period")


@pytest.mark.parametrize("first", [0, True, "10"])
def test_a_first_row_of_no_row_is_refused(*, first: int | bool | str) -> None:
    params = {**PARAMS, "sheet": "People", "header": "A8", "first_row": first}

    with pytest.raises(FetchError) as raised:
        wanted_of(source=_source(fetch="ons_dataset", params=params), model=WantedTable)

    assert "the number of the row its rows start in" in str(raised.value)


def test_a_source_may_say_its_figures_are_written_as_text() -> None:
    # With commas between their thousands and a revision's mark after them,
    # which the build reads and the fetch does not
    params = {
        **PARAMS,
        "sheet": "2",
        "header": "A6",
        "period_columns": True,
        "figure_commas": True,
        "revision_marks": True,
    }

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert (wanted.figure_commas, wanted.revision_marks) == (True, True)


@pytest.mark.parametrize("param", ["figure_commas", "revision_marks"])
def test_how_figures_are_written_is_refused_unless_a_flag(param: str) -> None:
    params = {**PARAMS, "sheet": "2", "header": "A6", param: "true"}

    with pytest.raises(FetchError) as raised:
        wanted_of(source=_source(fetch="ons_dataset", params=params), model=WantedTable)

    message = str(raised.value)
    assert param in message
    assert (
        "whether a comma parts its figures' thousands and a revision's mark may"
        " follow a figure, true or false"
    ) in message


class WantedSheet(Wanted):
    # A file and one param more it may give, as no pattern's model has yet
    SAYS: ClassVar[str] = "the type its file is served as, and its sheet"
    sheet: str | None = Field(default=None, alias="sheet", min_length=1, strict=True)


def test_a_param_a_source_may_give_alone_is_named_alone() -> None:
    source = _source(fetch="synthetic_pattern", params={"media_type": "text/csv"})

    with pytest.raises(FetchError) as raised:
        wanted_of(source=source, model=WantedSheet)

    assert (
        "params.filename_suffix, each text, and no others but params.sheet, which may"
        " be left out: "
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("model", "named"),
    [
        pytest.param(
            Wanted,
            "params.media_type, params.filename_prefix and params.filename_suffix,"
            " each text, and no others: ",
            id="a file",
        ),
        pytest.param(
            WantedTable,
            "params.media_type, params.filename_prefix, params.filename_suffix,"
            " params.sheet and params.header, each text, and no others but"
            " params.units_row, params.first_row, params.period_columns,"
            " params.period_unit,"
            " params.title,"
            " params.footer, params.period_cells, params.rolling_periods,"
            " params.keyless_rows, params.keyless_subtotals,"
            " params.figure_commas, params.revision_marks,"
            " params.after_periods, params.before_periods, params.rows_elsewhere,"
            " params.rows_elsewhere_by, params.month_periods, params.group_rows,"
            " params.group_rows_by, params.group_named_by and"
            " params.group_members, which may be left out: ",
            id="a file's table",
        ),
    ],
)
def test_a_source_without_its_params_is_refused_naming_its_pattern_and_them(
    model: type[Wanted], named: str
) -> None:
    source = _source(fetch="synthetic_pattern", params={"media_type": "text/csv"})

    with pytest.raises(FetchError) as raised:
        wanted_of(source=source, model=model)

    assert f"synthetic_pattern needs {named}" in str(raised.value)
    assert model.SAYS in str(raised.value)
