import shutil
from datetime import date
from typing import TYPE_CHECKING

import duckdb
import pytest

from fryer.cli.checkout import DATASETS
from fryer.core.declaration import Column, DeclaredValidator, DType, Table
from fryer.ui.areas import REGIONS
from fryer.ui.binned import Span
from fryer.ui.conditions import Condition, Operator
from fryer.ui.explore import (
    DEGREES,
    TRUTHS,
    Chartable,
    ChartKind,
    ExploreError,
    Filter,
    bands_of,
    brushed,
    chartables_of,
    charted_of,
    declared_values,
    drawn_of,
    explorable_of,
    explored_of,
    filters_of,
    round_width,
    span_of,
)
from fryer.ui.relation import counted
from fryer.ui.written import pounds, whole
from tests.cli.fixture import SALES
from tests.run.test_discovery import POSTCODES
from tests.store.sample_export import SECOND
from tests.ui.explore_space import SALES_ROWS, explore_space
from tests.ui.large_space import LIMITS
from tests.ui.space import exported_space

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.ui.explore import Explorable


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return explore_space(folder=tmp_path_factory.mktemp("explore"))


@pytest.fixture
def explorable(space: Path) -> Explorable:
    found = explorable_of(root=space, datasets=DATASETS, limits=LIMITS)
    assert found is not None
    return found


def _values(*, rows: str, column: str) -> duckdb.DuckDBPyRelation:
    # A relation of the values given, as SQL writes them, in one column
    return duckdb.connect().sql(f"SELECT * FROM (VALUES {rows}) AS held({column})")  # noqa: S608 - the test's own values


def test_nothing_is_explored_before_a_snapshot_is_published(tmp_path: Path) -> None:
    root = exported_space(folder=tmp_path, rows=[], run=SECOND)

    assert explorable_of(root=root, datasets=DATASETS, limits=LIMITS) is None


def test_every_table_readers_see_is_offered_with_the_directory_as_the_lookup(
    explorable: Explorable,
) -> None:
    # A raw asset has no declaration of its own name, so is not offered
    assert list(explorable.shown) == [SALES, POSTCODES, REGIONS]
    assert explorable.lookup is not None
    assert (explorable.lookup.asset, explorable.lookup.on) == (POSTCODES, "postcode")
    assert explorable.lookup.key == max(explorable.snapshot.keys[POSTCODES])


def test_a_table_no_longer_declared_or_not_to_be_shown_is_not_offered(
    space: Path, tmp_path: Path
) -> None:
    # Without the directory there is no lookup of postcodes, so no map
    datasets = tmp_path / "datasets"
    datasets.mkdir()
    shutil.copy(DATASETS / f"{SALES}.toml", datasets)
    declared = (DATASETS / f"{REGIONS}.toml").read_text(encoding="utf-8")
    hidden = declared.replace("\n[source]", "display = false\n\n[source]", 1)
    assert hidden != declared
    (datasets / f"{REGIONS}.toml").write_text(hidden, encoding="utf-8")

    found = explorable_of(root=space, datasets=datasets, limits=LIMITS)

    assert found is not None
    assert list(found.shown) == [SALES]
    assert found.lookup is None
    assert explored_of(explorable=found, asset=SALES).mapped is None


def test_an_asset_read_as_one_relation_offers_what_its_columns_declare(
    explorable: Explorable,
) -> None:
    explored = explored_of(explorable=explorable, asset=SALES)

    assert counted(relation=explored.relation) == SALES_ROWS
    assert explored.declaration.name == SALES
    assert (
        Filter(
            column="property_type",
            operator=Operator.IN,
            choices=(
                "detached",
                "semi_detached",
                "terraced",
                "flats_or_maisonettes",
                "other",
            ),
        )
        in explored.filters
    )
    assert [(each.column, each.kind) for each in explored.chartables[:3]] == [
        ("price", ChartKind.BANDS),
        ("date", ChartKind.OVER_TIME),
        ("postcode", ChartKind.COMMONEST),
    ]
    assert explored.mapped is not None
    assert explored.mapped.on == "postcode"


def test_an_asset_without_a_postcode_is_not_mapped(explorable: Explorable) -> None:
    assert explored_of(explorable=explorable, asset=REGIONS).mapped is None


def test_an_asset_not_offered_is_refused(explorable: Explorable) -> None:
    with pytest.raises(ExploreError):
        explored_of(explorable=explorable, asset=f"raw.{SALES}")


TABLE = Table(
    primary_key=("id",),
    columns={
        "id": Column(dtype=DType.STR),
        "sector": Column(dtype=DType.STR, map={"M": "mainstream", "S": "special"}),
        "level": Column(dtype=DType.STR),
        "note": Column(dtype=DType.STR),
        "open": Column(dtype=DType.BOOL),
        "pupils": Column(dtype=DType.I64),
        "urn": Column(dtype=DType.I64, kind="identifier"),
        "share": Column(dtype=DType.F64, kind="share", digits=6),
        "cost": Column(dtype=DType.I64, kind="money_gbp"),
        "seen": Column(dtype=DType.DATETIME),
        "day": Column(dtype=DType.DATE, kind="event_date"),
        "shape": Column(dtype=DType.GEOMETRY),
    },
    validators=(
        DeclaredValidator(
            name="allowed_values",
            params={"column": "level", "allowed": ("region", "area")},
        ),
        DeclaredValidator(
            name="allowed_values", params={"column": "note", "allowed": "odd"}
        ),
    ),
)


def test_each_dtype_is_filtered_as_the_declaration_says() -> None:
    filters = filters_of(table=TABLE, columns=TABLE.columns)

    assert [(each.name, each.choices) for each in filters] == [
        ("id.contains", None),
        ("sector.in", ("mainstream", "special")),
        ("level.in", ("region", "area")),
        # Allowed values that are not a list name none
        ("note.contains", None),
        ("open.equals", TRUTHS),
        ("pupils.from", None),
        ("pupils.up_to", None),
        ("urn.from", None),
        ("urn.up_to", None),
        ("share.from", None),
        ("share.up_to", None),
        ("cost.from", None),
        ("cost.up_to", None),
        ("seen.from", None),
        ("seen.up_to", None),
        ("day.from", None),
        ("day.up_to", None),
    ]


def test_a_column_the_declaration_names_no_values_of_has_none() -> None:
    assert declared_values(table=TABLE, column="id") == ()


def test_dates_and_money_are_charted_first_and_ids_floats_and_shapes_not() -> None:
    charted = chartables_of(columns=TABLE.columns, primary_key=TABLE.primary_key)

    assert [(each.column, each.kind, each.money) for each in charted] == [
        ("cost", ChartKind.BANDS, True),
        ("day", ChartKind.OVER_TIME, False),
        ("sector", ChartKind.COMMONEST, False),
        ("level", ChartKind.COMMONEST, False),
        ("note", ChartKind.COMMONEST, False),
        ("open", ChartKind.COMMONEST, False),
        ("pupils", ChartKind.BANDS, False),
        ("seen", ChartKind.OVER_TIME, False),
    ]


@pytest.mark.parametrize(
    ("at_least", "width"),
    [(0.3, 1), (1, 1), (1.5, 2), (3, 5), (7, 10), (45_000, 50_000)],
)
def test_a_band_is_a_round_width(at_least: float, width: int) -> None:
    assert round_width(at_least=at_least) == width


def test_bands_run_from_nothing_to_above_all_but_the_highest_hundredth() -> None:
    # 100 values, 1 to 99 and one far above them
    rows = ", ".join(f"({each})" for each in [*range(1, 100), 1_000_000])

    bands = bands_of(relation=_values(rows=rows, column="v"), column="v", money=True)

    assert bands is not None
    assert (bands.bottom, bands.top, bands.width, bands.written) == (
        0,
        100,
        5,
        pounds,
    )


def test_bands_reach_below_nothing_for_a_value_below_it() -> None:
    bands = bands_of(
        relation=_values(rows="(-120), (30)", column="v"), column="v", money=False
    )

    assert bands is not None
    assert (bands.bottom, bands.top, bands.width, bands.written) == (
        -120,
        30,
        5,
        whole,
    )


def test_bands_of_one_value_are_one_band_wide() -> None:
    bands = bands_of(relation=_values(rows="(0)", column="v"), column="v", money=False)

    assert bands is not None
    assert (bands.bottom, bands.top) == (0, 1)


def test_no_value_has_no_bands_nor_span() -> None:
    nothing = _values(rows="(NULL::BIGINT)", column="v")

    assert bands_of(relation=nothing, column="v", money=False) is None
    assert span_of(relation=nothing, column="v") is None


def test_up_to_ten_years_are_drawn_by_month_and_more_by_year() -> None:
    months = _values(rows="(DATE '2015-01-31'), (DATE '2024-12-01')", column="d")
    years = _values(rows="(DATE '2015-01-31'), (DATE '2025-01-01')", column="d")

    assert span_of(relation=months, column="d") == Span.MONTH
    assert span_of(relation=years, column="d") == Span.YEAR


def test_a_number_is_charted_in_bands_a_brush_across_which_asks_for_them() -> None:
    rows = ", ".join(f"({each})" for each in range(1, 101))
    charted = charted_of(
        relation=_values(rows=rows, column="v"),
        chartable=Chartable(column="v", kind=ChartKind.BANDS, money=False),
        subtitle="Synthetic",
    )

    assert charted.chart is not None
    assert charted.chart.to_dict()["title"]["text"] == "Rows by v"
    assert brushed(charted=charted, selected={"band_bottom": [0, 9]}) == (
        Condition(column="v", operator=Operator.UP_TO, values=(10,)),
    )


def test_a_date_is_charted_over_time_a_brush_across_which_asks_for_its_months() -> None:
    charted = charted_of(
        relation=_values(rows="(DATE '2020-01-05'), (DATE '2020-03-01')", column="v"),
        chartable=Chartable(column="v", kind=ChartKind.OVER_TIME, money=False),
        subtitle="Synthetic",
    )

    assert charted.span == Span.MONTH
    assert charted.chart is not None
    assert charted.chart.to_dict()["title"]["text"] == "Rows each month by v"
    # 1 February 2020, in milliseconds since 1970
    february = 1_580_515_200_000
    assert brushed(charted=charted, selected={"start": [february, february]}) == (
        Condition(column="v", operator=Operator.FROM, values=(date(2020, 2, 1),)),
        Condition(column="v", operator=Operator.BELOW, values=(date(2020, 3, 1),)),
    )


def test_text_is_charted_by_its_commonest_values_and_not_brushed() -> None:
    charted = charted_of(
        relation=_values(rows="('a'), ('b'), ('a')", column="v"),
        chartable=Chartable(column="v", kind=ChartKind.COMMONEST, money=False),
        subtitle="Synthetic",
    )

    assert charted.chart is not None
    assert charted.chart.to_dict()["title"]["text"] == "The commonest values of v"
    assert brushed(charted=charted, selected={"start": [0, 1]}) == ()


@pytest.mark.parametrize(
    ("kind", "rows"),
    [(ChartKind.BANDS, "(NULL::BIGINT)"), (ChartKind.OVER_TIME, "(NULL::DATE)")],
)
def test_no_value_draws_no_chart(kind: ChartKind, rows: str) -> None:
    charted = charted_of(
        relation=_values(rows=rows, column="v"),
        chartable=Chartable(column="v", kind=kind, money=False),
        subtitle="Synthetic",
    )

    assert charted.chart is None
    assert brushed(charted=charted, selected={}) == ()


def test_the_rows_are_mapped_by_their_postcodes(explorable: Explorable) -> None:
    explored = explored_of(explorable=explorable, asset=SALES)
    assert explored.mapped is not None

    drawn = drawn_of(relation=explored.relation, mapped=explored.mapped)

    assert (drawn.gridded.placed, drawn.gridded.rows) == (SALES_ROWS, SALES_ROWS)
    assert drawn.chart is not None
    assert str(DEGREES) in drawn.chart.to_dict()["title"]["subtitle"]


def test_rows_none_of_which_is_placed_draw_no_map(explorable: Explorable) -> None:
    explored = explored_of(explorable=explorable, asset=SALES)
    assert explored.mapped is not None

    drawn = drawn_of(
        relation=explored.relation.filter("price < 0"), mapped=explored.mapped
    )

    assert drawn.gridded.frame.is_empty()
    assert drawn.chart is None
