from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, ClassVar

import pytest
from pydantic import Field

from fryer.core.declaration import Source
from fryer.fetch.errors import FetchError
from fryer.fetch.named_file import (
    Held,
    Wanted,
    WantedOffered,
    WantedOfferedTable,
    WantedTable,
    chosen,
    newest,
    wanted_of,
)
from tests.core.declarations import (
    AFTER,
    BEFORE,
    ELSEWHERE,
    GROUPS,
    KEYLESS,
    MEMBERS,
    MONTHS,
    OTHER_SHEETS,
    REGIONS,
    SHEETS_KEY,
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


# A page that attaches each edition beside those before it, each named by the
# day it was published, as Defra's family food datasets are, the newest of one
# no more than 15 months before the clock's
DATED = WantedOffered.model_validate(
    {**PARAMS, "filename_date": "%d%b%y", "months_back": 15}
)
EDITIONS = [f"{PREFIX}6Nov25{SUFFIX}", f"{PREFIX}17Sep26{SUFFIX}"]
TODAY = date(2027, 1, 2)


def _newest(
    *,
    names: list[str],
    fetched: str | None = None,
    today: date = TODAY,
    wanted: WantedOffered = DATED,
) -> File:
    # Of the files offered, the newest editions, and of those the one chosen
    kept = newest(
        offered=[_file(name=name) for name in names],
        wanted=wanted,
        holder=PAGE,
        verb="attaches",
        held=Held(fetched=fetched, today=today),
    )
    return chosen(offered=kept, wanted=wanted, holder=PAGE, verb="attaches")


@pytest.mark.parametrize(
    "names",
    [
        EDITIONS,
        list(reversed(EDITIONS)),
        # Another file, and an older edition of the same year, beside them
        ["synthetic_other_18Dec26.csv", f"{PREFIX}17Mar26{SUFFIX}", *EDITIONS],
    ],
)
def test_the_edition_of_the_newest_day_is_chosen(names: list[str]) -> None:
    assert _newest(names=names).filename == f"{PREFIX}17Sep26{SUFFIX}"


def test_one_edition_alone_is_chosen() -> None:
    assert _newest(names=EDITIONS[1:]).filename == EDITIONS[1]


def test_a_source_that_dates_no_edition_keeps_every_file_offered() -> None:
    # So a page that attaches two files so named is refused, as before
    offered = [_file(name=name) for name in EDITIONS]
    wanted = WantedOffered.model_validate(PARAMS)

    kept = newest(
        offered=offered,
        wanted=wanted,
        holder=PAGE,
        verb="attaches",
        held=Held(fetched=None, today=TODAY),
    )

    assert kept == offered


@pytest.mark.parametrize(
    "undated",
    [
        # Marked as revised after its day, or named by no day
        f"{PREFIX}17Sep26_revised{SUFFIX}",
        f"{PREFIX}latest{SUFFIX}",
        f"{PREFIX}{SUFFIX}",
    ],
)
def test_an_edition_whose_name_gives_no_day_so_written_is_refused(
    undated: str,
) -> None:
    # Which edition it is, and so which is newest, is not known
    with pytest.raises(FetchError) as raised:
        _newest(names=[*EDITIONS, undated])

    assert (
        f"{PAGE} attaches {undated}, named {PREFIX}...{SUFFIX} but with no day"
        " written as %d%b%y between, so which edition each is, and which is"
        " newest, is not known"
    ) in str(raised.value)


def test_two_editions_of_the_newest_day_are_refused() -> None:
    # As a file uploaded twice would be
    twice = [*EDITIONS, f"{PREFIX}17sep26{SUFFIX}"]

    with pytest.raises(FetchError) as raised:
        _newest(names=twice)

    assert (
        f"{PAGE} attaches 2 files named {PREFIX}...{SUFFIX}, so which one a key reads"
        f" is not known: {PREFIX}17Sep26{SUFFIX}, {PREFIX}17sep26{SUFFIX}"
    ) in str(raised.value)


def test_no_edition_so_named_is_refused_as_before() -> None:
    with pytest.raises(FetchError) as raised:
        _newest(names=["synthetic_other_17Sep26.csv"])

    assert (
        f"{PAGE} attaches no file named {PREFIX}...{SUFFIX}; the files it attaches:"
        " synthetic_other_17Sep26.csv"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "fetched",
    [
        # Never fetched
        None,
        # Last fetched from the edition before, or the newest itself
        _file(name=EDITIONS[0]).url,
        _file(name=EDITIONS[1]).url,
        # Or from a file not so named, as before its declaration moved it, or
        # so named but of no day
        _file(name="synthetic_other_18Dec26.csv").url,
        _file(name=f"{PREFIX}latest{SUFFIX}").url,
    ],
)
def test_the_newest_is_chosen_whatever_the_key_was_fetched_from_before(
    fetched: str | None,
) -> None:
    assert _newest(names=EDITIONS, fetched=fetched).filename == EDITIONS[1]


@pytest.mark.parametrize(
    ("prefix", "fetched"),
    [
        (PREFIX, f"https://files.example.org/{PREFIX}17Sep26{SUFFIX}"),
        # Its name written in the url as the host quotes it
        ("synthetic use ", "https://files.example.org/synthetic%20use%2017Sep26.csv"),
    ],
)
def test_an_edition_older_than_the_key_was_last_fetched_from_is_refused(
    prefix: str, fetched: str
) -> None:
    # As a page would offer once the newest were withdrawn, which would put
    # readers back on the edition before without a word
    wanted = WantedOffered.model_validate(
        {
            **PARAMS,
            "filename_prefix": prefix,
            "filename_date": "%d%b%y",
            "months_back": 15,
        }
    )

    with pytest.raises(FetchError) as raised:
        _newest(names=[f"{prefix}6Nov25{SUFFIX}"], fetched=fetched, wanted=wanted)

    assert (
        f"{PAGE} attaches no file named {prefix}...{SUFFIX} of 2026-09-17 or later,"
        f" the day of {fetched}, which the key was last fetched from, its newest"
        " being of 2025-11-06: no older file is taken for the newest"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "today",
    [
        # The clock's month 15 months after September 2026's, at its end, or
        # the newest's own, at its start, before the newest's day
        date(2027, 12, 31),
        date(2026, 9, 1),
    ],
)
def test_a_newest_as_old_as_the_source_allows_is_chosen(today: date) -> None:
    assert _newest(names=EDITIONS, today=today).filename == EDITIONS[1]


@pytest.mark.parametrize(
    ("names", "today", "newest"),
    [
        # A day mistyped, 62 for 26, beside the editions
        pytest.param([*EDITIONS, f"{PREFIX}17Sep62{SUFFIX}"], TODAY, "2062-09-17"),
        # The newest of a month after the clock's, as a clock behind would see
        pytest.param(EDITIONS, date(2026, 8, 31), "2026-09-17"),
    ],
    ids=["a day mistyped", "a clock behind"],
)
def test_a_newest_of_a_month_after_the_clocks_is_refused(
    names: list[str], today: date, newest: str
) -> None:
    # It would be taken for the newest, and held to, as no edition after it
    # would be newer
    with pytest.raises(FetchError) as raised:
        _newest(names=names, today=today)

    month = f"{today:%Y-%m}"
    assert (
        f"{PAGE} attaches no file named {PREFIX}...{SUFFIX} of {month}, the clock's"
        f" month, or before, its newest being of {newest}, after it: a day"
        " mistyped, as 17Sep62 for 17Sep26, which would be taken for the newest"
    ) in str(raised.value)


def test_a_newest_older_than_the_source_allows_is_refused() -> None:
    # As it is once an edition is late, or named otherwise, as
    # synthetic_Use_16Sep27.csv, beside those before it, which still fit
    names = [*EDITIONS, "synthetic_Use_16Sep27.csv"]

    with pytest.raises(FetchError) as raised:
        _newest(names=names, today=date(2028, 1, 1))

    assert (
        f"{PAGE} attaches no file named {PREFIX}...{SUFFIX} of 2026-10 or later,"
        " params.months_back's 15 months before the clock's month, 2028-01, its"
        " newest being of 2026-09-17: an edition late, or one named otherwise,"
        " which those before it would hide"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"filename_date": "%d%b%y"}, id="a day and no age"),
        pytest.param({"months_back": 15}, id="an age and no day"),
    ],
)
def test_how_a_page_dates_its_editions_is_given_whole(
    params: Mapping[str, str | int],
) -> None:
    source = _source(fetch="govuk_attachment", params={**PARAMS, **params})

    with pytest.raises(FetchError) as raised:
        wanted_of(source=source, model=WantedOffered)

    assert (
        "params.filename_date and params.months_back are given together, how a page"
        " dates each edition and how old its newest may be"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"filename_date": 5, "months_back": 15}, id="a day not text"),
        pytest.param({"filename_date": "", "months_back": 15}, id="an empty day"),
        pytest.param(
            {"filename_date": "%d%b%y", "months_back": -1}, id="a negative age"
        ),
        pytest.param(
            {"filename_date": "%d%b%y", "months_back": "15"}, id="an age not a number"
        ),
    ],
)
def test_how_a_page_dates_its_editions_is_refused_unless_as_read(
    params: Mapping[str, str | int],
) -> None:
    source = _source(fetch="govuk_attachment", params={**PARAMS, **params})

    with pytest.raises(FetchError) as raised:
        wanted_of(source=source, model=WantedOffered)

    assert WantedOffered.SAYS in str(raised.value)


def test_a_workbook_a_page_offers_may_be_dated_as_any_file_it_offers() -> None:
    params = {
        **PARAMS,
        "sheet": "Household_quantity",
        "header": "A5",
        "filename_date": "%d%b%y",
        "months_back": 15,
    }

    wanted = wanted_of(
        source=_source(fetch="govuk_spreadsheet", params=params),
        model=WantedOfferedTable,
    )

    assert wanted.dated() == DATED.dated()
    assert wanted.sheet == "Household_quantity"


def test_an_ons_datasets_workbook_gives_no_day_of_its_edition() -> None:
    # Its page names its newest edition, so a day its file's name gives is
    # refused, as any param the model does not know is
    params = {
        **PARAMS,
        "sheet": "Table_1",
        "header": "A5",
        "filename_date": "%d%b%y",
        "months_back": 15,
    }

    with pytest.raises(FetchError) as raised:
        wanted_of(source=_source(fetch="ons_dataset", params=params), model=WantedTable)

    assert "filename_date" in str(raised.value)
    assert "Extra inputs are not permitted" in str(raised.value)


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
        "and no others but params.sheet, params.units_row, params.first_row,"
        " params.unheaded_columns, params.blank_columns, params.period_columns,"
        " params.period_unit, params.title, params.footer, params.period_cells,"
        " params.rolling_periods, params.quarter_cells, params.quarters_from,"
        " params.keyless_rows, params.keyless_subtotals,"
        " params.figure_commas, params.revision_marks, params.after_periods,"
        " params.before_periods, params.rows_elsewhere, params.rows_elsewhere_by,"
        " params.month_periods,"
        " params.group_rows, params.group_rows_by, params.group_named_by,"
        " params.group_members, params.sheets, params.sheets_keyed_by and"
        " params.sheets_passed_over, which may be left out"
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


# The sheets of a table read across several, the column naming each row's
# sheet and the workbook's other sheets, which the build reads and the fetch
# does not
ACROSS_SHEETS = {
    "sheets": "; ".join(REGIONS),
    "sheets_keyed_by": SHEETS_KEY,
    "sheets_passed_over": "; ".join(OTHER_SHEETS),
}


def test_a_source_may_give_the_sheets_its_table_is_read_across() -> None:
    params = {**PARAMS, **ACROSS_SHEETS, "header": "A3"}

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert wanted.sheet is None
    assert (wanted.sheets, wanted.sheets_keyed_by, wanted.sheets_passed_over) == (
        "; ".join(REGIONS),
        SHEETS_KEY,
        "; ".join(OTHER_SHEETS),
    )


@pytest.mark.parametrize(
    "sheets",
    [
        pytest.param({}, id="neither"),
        pytest.param({"sheet": "Table_2", **ACROSS_SHEETS}, id="both"),
    ],
)
def test_a_source_gives_its_sheet_or_the_sheets_it_is_read_across(
    sheets: Mapping[str, str],
) -> None:
    params = {**PARAMS, **sheets, "header": "A3"}

    with pytest.raises(FetchError) as raised:
        wanted_of(source=_source(fetch="ons_dataset", params=params), model=WantedTable)

    assert (
        "params.sheet or params.sheets is given, and not both: the sheet a key's"
        " table is on, or the sheets it is read across"
    ) in str(raised.value)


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


def test_a_source_may_say_its_headers_blank_cells_and_its_quarters() -> None:
    # A column its header leaves blank, read by a name given, one blank
    # throughout, and a column of quarters from a year, which the build reads
    # and the fetch does not
    params = {
        **PARAMS,
        "sheet": "Current",
        "header": "A6",
        "unheaded_columns": "A: quarter",
        "blank_columns": "B",
        "quarter_cells": "quarter",
        "quarters_from": 1959,
    }

    wanted = wanted_of(
        source=_source(fetch="ons_dataset", params=params), model=WantedTable
    )

    assert (
        wanted.unheaded_columns,
        wanted.blank_columns,
        wanted.quarter_cells,
        wanted.quarters_from,
    ) == ("A: quarter", "B", "quarter", 1959)


@pytest.mark.parametrize("first", [0, True, "1959"])
def test_a_first_quarters_year_of_no_year_is_refused(
    *, first: int | bool | str
) -> None:
    params = {
        **PARAMS,
        "sheet": "Current",
        "header": "A6",
        "quarter_cells": "quarter",
        "quarters_from": first,
    }

    with pytest.raises(FetchError) as raised:
        wanted_of(source=_source(fetch="ons_dataset", params=params), model=WantedTable)

    assert "its column of quarters and the year of the first" in str(raised.value)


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
            WantedOffered,
            "params.media_type, params.filename_prefix and params.filename_suffix,"
            " each text, and no others but params.filename_date and"
            " params.months_back, which may be left out: ",
            id="a file among those offered",
        ),
        pytest.param(
            WantedOfferedTable,
            "params.media_type, params.filename_prefix, params.filename_suffix and"
            " params.header, each text, and no others but params.filename_date,"
            " params.months_back, params.sheet, params.units_row,",
            id="a workbook's table among those offered",
        ),
        pytest.param(
            WantedTable,
            "params.media_type, params.filename_prefix, params.filename_suffix and"
            " params.header, each text, and no others but params.sheet,"
            " params.units_row, params.first_row, params.unheaded_columns,"
            " params.blank_columns, params.period_columns, params.period_unit,"
            " params.title,"
            " params.footer, params.period_cells, params.rolling_periods,"
            " params.quarter_cells, params.quarters_from,"
            " params.keyless_rows, params.keyless_subtotals,"
            " params.figure_commas, params.revision_marks,"
            " params.after_periods, params.before_periods, params.rows_elsewhere,"
            " params.rows_elsewhere_by, params.month_periods, params.group_rows,"
            " params.group_rows_by, params.group_named_by, params.group_members,"
            " params.sheets, params.sheets_keyed_by and params.sheets_passed_over,"
            " which may be left out: ",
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
