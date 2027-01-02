from typing import TYPE_CHECKING

import pytest

from fryer.core.capped_figures import capped_figures_of
from fryer.core.load import DeclarationError, load_declaration
from tests.core.declarations import (
    CAPPED_FLAGS,
    CAPPED_SPREADSHEET,
    SPREADSHEET,
    WIDE_SPREADSHEET,
    write_declaration,
)

if TYPE_CHECKING:
    from pathlib import Path

VISITS = "example.visits"
PARAM = 'capped_figures = "visits; share"\n'
SHARE_FLAG = '[table.columns.share_capped]\ndtype = "bool"\n'


def _problems(*, tmp_path: Path, text: str, name: str) -> str:
    path = write_declaration(directory=tmp_path, name=name, text=text)
    with pytest.raises(DeclarationError) as raised:
        load_declaration(path=path)
    return str(raised.value)


def test_a_table_that_names_its_capped_figures_loads(tmp_path: Path) -> None:
    path = write_declaration(
        directory=tmp_path, name="example.visits", text=CAPPED_SPREADSHEET
    )

    source = load_declaration(path=path).source

    assert source is not None
    assert capped_figures_of(source=source) == ("visits", "share")


def test_a_source_that_names_none_reads_every_figure_as_written(
    tmp_path: Path,
) -> None:
    path = write_declaration(
        directory=tmp_path, name="example.visits", text=SPREADSHEET
    )

    source = load_declaration(path=path).source

    assert source is not None
    assert capped_figures_of(source=source) is None


@pytest.mark.parametrize(
    ("given", "says"),
    [
        pytest.param(
            'capped_figures = "visits;"',
            "params.capped_figures is the columns whose figures may stand past a"
            " cap, as 104+, parted by ;, and none of them empty, which names no"
            " column",
            id="a part empty",
        ),
        pytest.param(
            "capped_figures = true",
            "params.capped_figures is text: the columns whose figures may stand"
            " past a cap",
            id="no text",
        ),
    ],
)
def test_capped_figures_not_written_as_columns_are_refused(
    tmp_path: Path, given: str, says: str
) -> None:
    text = CAPPED_SPREADSHEET.replace(PARAM, f"{given}\n", 1)

    assert f"source.params: {says}" in _problems(
        tmp_path=tmp_path, text=text, name=VISITS
    )


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(
            'attribution = "Synthetic"\n',
            'attribution = "Synthetic"\nbuild = "fryer.derive.visits:built"\n',
            id="a build of its own",
        ),
        pytest.param(
            'fetch = "http_spreadsheet"\n', 'fetch = "http_file"\n', id="no workbook"
        ),
        pytest.param(
            CAPPED_SPREADSHEET[CAPPED_SPREADSHEET.index("[table]") :],
            "",
            id="no table",
        ),
    ],
)
def test_capped_figures_are_refused_where_no_config_driven_build_reads_them(
    tmp_path: Path, old: str, new: str
) -> None:
    text = CAPPED_SPREADSHEET.replace(old, new, 1)

    assert (
        "source.params: params.capped_figures is read by the config-driven build of"
        " a workbook's table alone"
    ) in _problems(tmp_path=tmp_path, text=text, name=VISITS)


@pytest.mark.parametrize("pattern", ["govuk_spreadsheet", "ons_dataset"])
def test_capped_figures_are_refused_where_a_fetch_reads_the_layout(
    tmp_path: Path, pattern: str
) -> None:
    # Whose fetch would refuse the param, as it reads each of the layout's
    text = CAPPED_SPREADSHEET.replace(
        'fetch = "http_spreadsheet"\n', f'fetch = "{pattern}"\n', 1
    )

    assert (
        "source.params: params.capped_figures is read by the build of"
        f" http_spreadsheet alone, as {pattern} reads the params of its layout in"
        " its fetch, so a source of it gives none"
    ) in _problems(tmp_path=tmp_path, text=text, name=VISITS)


def test_capped_figures_of_period_columns_are_refused(tmp_path: Path) -> None:
    # Whose figures are read into one value
    old = "period_columns = true\n"
    text = (
        WIDE_SPREADSHEET.replace(old, f'{old}capped_figures = "value"\n', 1)
        + '[table.columns.value_capped]\ndtype = "bool"\n'
    )

    assert (
        "source.params: params.capped_figures names the columns whose figures may"
        " stand past a cap, where params.period_columns reads every figure into"
        " value, so a source gives one or the other"
    ) in _problems(tmp_path=tmp_path, text=text, name="example.homes")


@pytest.mark.parametrize(
    ("given", "named"),
    [
        pytest.param('"visits; shares"', "shares", id="not declared"),
        pytest.param('"site"', "site", id="of the key"),
        pytest.param('"month"', "month", id="no number"),
        pytest.param('"share; share"', "a column twice", id="twice"),
    ],
)
def test_capped_figures_name_each_figure_once(
    tmp_path: Path, given: str, named: str
) -> None:
    text = CAPPED_SPREADSHEET.replace(PARAM, f"capped_figures = {given}\n", 1)

    assert (
        f"source.params: params.capped_figures names {named}, where each it names"
        " is a column the table declares a number outside its key, once"
    ) in _problems(tmp_path=tmp_path, text=text, name=VISITS)


@pytest.mark.parametrize(
    "new",
    [
        pytest.param("", id="not declared"),
        pytest.param(SHARE_FLAG.replace('"bool"', '"str"'), id="not a bool"),
        pytest.param(f'{SHARE_FLAG}source_name = "Capped"\n', id="read from a cell"),
    ],
)
def test_capped_figures_need_their_flags_declared_beside_them(
    tmp_path: Path, new: str
) -> None:
    # The reader adds each under its own name, so no header cell is read into it
    assert SHARE_FLAG in CAPPED_FLAGS
    text = CAPPED_SPREADSHEET.replace(SHARE_FLAG, new, 1)

    assert (
        "table: params.capped_figures adds share_capped beside the column it names,"
        " true where a figure stands past its cap, so the table declares it, a bool"
        " read by its own name alone"
    ) in _problems(tmp_path=tmp_path, text=text, name=VISITS)
