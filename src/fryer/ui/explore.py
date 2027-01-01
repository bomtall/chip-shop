from dataclasses import dataclass
from enum import StrEnum, auto
from math import ceil, floor
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.declaration import AssetFormat, DType
from fryer.core.load import load_declaration
from fryer.core.vocabulary import ColumnKind, of_kind
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui.binned import (
    PERIODS,
    ROWS,
    Bands,
    Span,
    brushed_bands,
    brushed_periods,
    commonest,
    histogram,
    over_time,
)
from fryer.ui.charts import (
    Banded,
    Measure,
    Titled,
    Unit,
    band_bars,
    brushable,
    category_bars,
    cell_map,
    period_bars,
)
from fryer.ui.conditions import Operator, param_name
from fryer.ui.gridded import Places, gridded
from fryer.ui.relation import (
    columns_of,
    connected,
    contents_of,
    fetched,
    quoted,
    relation_of,
)
from fryer.ui.snapshot import newest_snapshot, published
from fryer.ui.written import pounds, whole
from fryer.validate.validator import ValidatorName

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    import altair as alt
    import duckdb

    from fryer.core.declaration import AssetName, Column, Declaration, Key, Table
    from fryer.core.ids import ContentHash
    from fryer.run.output import AssetFreshness
    from fryer.store.exported import Exported
    from fryer.ui.conditions import Condition
    from fryer.ui.gridded import Gridded
    from fryer.ui.relation import Limits
    from fryer.ui.snapshot import Published, Snapshot

# The Explore page of any asset readers see, generated from its declaration
# and the columns its objects hold, with no code of its own: each column's
# dtype and kind choose how it is filtered and charted, and a postcode is
# mapped by the lookup that places one, so a new asset is explored as it is
# declared. Every answer is a query of the large-data components, so only a
# page of rows, the bins of a chart or the cells of a map leave DuckDB

# About how many bands a histogram is cut in, and the share of its values
# its bands run to: the rest are in its last band, as the few sales of
# hundreds of millions would leave every other band empty
BANDED = 40
BANDED_SHARE = 0.99
# The widths a band is, in each power of ten, as a person counts
_STEPS = (1, 2, 5)
# A chart over time is drawn by month up to ten years of them, and by year
# beyond, so a bar stays wide enough to brush
MONTHS_DRAWN = 120
# The commonest values a chart of a column of text names
NAMED = 10
# The side of a map's cells, in degrees, about 5 km, at which the full price
# paid data fills 8,184 cells
DEGREES = 0.05
# The values a truth is filtered by, as the address writes them
TRUTHS = ("true", "false")
ROWS_COUNTED = Measure(column=ROWS, title="Rows", unit=Unit.COUNT)
# The dtypes given a range
_ORDERED = frozenset({DType.I64, DType.F64, DType.DATE, DType.DATETIME})


class ExploreError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class Filter:
    # A filter a page offers for a column, named as the address keeps it,
    # with the values it is picked from where the declaration says which a
    # column holds, and None where a person types one
    column: str
    operator: Operator
    choices: tuple[str, ...] | None

    @property
    def name(self) -> str:
        return param_name(column=self.column, operator=self.operator)


@dataclass(frozen=True, kw_only=True)
class Shown:
    # An asset the page may show, and the table it declares
    declaration: Declaration
    table: Table


class ChartKind(StrEnum):
    # A number's bands, a date's periods, or the commonest values of text
    BANDS = auto()
    OVER_TIME = auto()
    COMMONEST = auto()


@dataclass(frozen=True, kw_only=True)
class Chartable:
    column: str
    kind: ChartKind
    # Bands of money are in pounds
    money: bool


@dataclass(frozen=True, kw_only=True)
class Lookup:
    # A table placing each postcode by latitude and longitude, in its newest
    # key readers see, as the postcode directory does
    asset: AssetName
    key: Key
    content: ContentHash
    on: str
    latitude: str
    longitude: str


@dataclass(frozen=True, kw_only=True)
class Explorable:
    # What the page reads once a session: the newest snapshot, the
    # declarations of the assets in it it may show, and the session's DuckDB
    root: Path
    exported: Exported
    snapshot: Snapshot
    freshness: tuple[AssetFreshness, ...]
    shown: Mapping[AssetName, Shown]
    lookup: Lookup | None
    connection: duckdb.DuckDBPyConnection


@dataclass(frozen=True, kw_only=True)
class Mapped:
    # The column rows are placed by, and the lookup's places
    on: str
    lookup: Lookup
    places: Places


@dataclass(frozen=True, kw_only=True)
class Explored:
    # One asset as readers see it, every key as one relation, and what its
    # declared columns offer; a column its objects hold that is no longer
    # declared is shown, but neither filtered nor charted
    declaration: Declaration
    published: Published
    relation: duckdb.DuckDBPyRelation
    columns: Mapping[str, Column]
    filters: tuple[Filter, ...]
    chartables: tuple[Chartable, ...]
    mapped: Mapped | None


@dataclass(frozen=True, kw_only=True)
class Charted:
    # A chart of the rows, and the bands or periods a brush across it is read
    # by; chart is None where the rows hold no value to chart
    chartable: Chartable
    chart: alt.Chart | alt.LayerChart | None
    bands: Bands | None
    span: Span | None


@dataclass(frozen=True, kw_only=True)
class Drawn:
    # The map's cells, and the chart of them, None where no row is placed
    gridded: Gridded
    chart: alt.TopLevelMixin | None


def explorable_of(*, root: Path, datasets: Path, limits: Limits) -> Explorable | None:
    # None until a snapshot is published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    shown = shown_of(snapshot=snapshot, datasets=datasets)
    return Explorable(
        root=root,
        exported=found,
        snapshot=snapshot,
        freshness=freshness(exported=found),
        shown=shown,
        lookup=lookup_of(snapshot=snapshot, shown=shown),
        connection=connected(limits=limits),
    )


def shown_of(*, snapshot: Snapshot, datasets: Path) -> dict[AssetName, Shown]:
    # The tables of the snapshot declared in the checkout, by name, whose
    # terms let the console show their data. A raw asset has no declaration
    # of its name, and one no longer declared has none to explore it by
    shown: dict[AssetName, Shown] = {}
    for asset in sorted(snapshot.keys):
        path = datasets / f"{asset}.toml"
        if not path.is_file():
            continue
        declaration = load_declaration(path=path)
        table = declaration.table
        listed = declaration.format == AssetFormat.TABLE and declaration.display
        if table is not None and listed:
            shown[asset] = Shown(declaration=declaration, table=table)
    return shown


def lookup_of(*, snapshot: Snapshot, shown: Mapping[AssetName, Shown]) -> Lookup | None:
    # The first by name whose one primary key column is a postcode, with a
    # latitude and a longitude; None where the snapshot holds none
    for asset, each in shown.items():
        table = each.table
        keyed = table.primary_key
        latitudes = of_kind(table=table, kind=ColumnKind.LATITUDE)
        longitudes = of_kind(table=table, kind=ColumnKind.LONGITUDE)
        postcode = (
            len(keyed) == 1 and table.columns[keyed[0]].kind == ColumnKind.POSTCODE
        )
        if postcode and latitudes and longitudes:
            keys = snapshot.keys[asset]
            newest = max(keys)
            return Lookup(
                asset=asset,
                key=newest,
                content=keys[newest],
                on=keyed[0],
                latitude=latitudes[0],
                longitude=longitudes[0],
            )
    return None


def explored_of(*, explorable: Explorable, asset: AssetName) -> Explored:
    shown = explorable.shown.get(asset)
    read = (
        None
        if shown is None
        else published(
            root=explorable.root,
            exported=explorable.exported,
            snapshot=explorable.snapshot,
            asset=asset,
        )
    )
    if shown is None or read is None:
        msg = f"{asset} is no table of the snapshot the console may show"
        raise ExploreError(msg)
    table = shown.table
    relation = relation_of(
        connection=explorable.connection,
        root=explorable.root,
        contents=contents_of(published=read),
    )
    columns = {
        name: table.columns[name]
        for name in columns_of(relation=relation)
        if name in table.columns
    }
    return Explored(
        declaration=shown.declaration,
        published=read,
        relation=relation,
        columns=columns,
        filters=filters_of(table=table, columns=columns),
        chartables=chartables_of(columns=columns, primary_key=table.primary_key),
        mapped=_mapped(explorable=explorable, columns=columns),
    )


def filters_of(*, table: Table, columns: Mapping[str, Column]) -> tuple[Filter, ...]:
    # Text the declaration says the values of is picked from them, and other
    # text searched; a truth is picked; a number or a time is given a range;
    # and a shape is not filtered
    filters: list[Filter] = []
    for name, column in columns.items():
        if column.dtype == DType.STR:
            values = declared_values(table=table, column=name)
            filters.append(
                Filter(column=name, operator=Operator.IN, choices=values)
                if values
                else Filter(column=name, operator=Operator.CONTAINS, choices=None)
            )
        elif column.dtype == DType.BOOL:
            filters.append(
                Filter(column=name, operator=Operator.EQUALS, choices=TRUTHS)
            )
        elif column.dtype in _ORDERED:
            filters.extend(
                Filter(column=name, operator=operator, choices=None)
                for operator in (Operator.FROM, Operator.UP_TO)
            )
    return tuple(filters)


def declared_values(*, table: Table, column: str) -> tuple[str, ...]:
    # The values an allowed_values check holds the column to, or else those
    # its map gives it, in the declaration's order; none where it says none
    for validator in table.validators:
        allowed = validator.params.get("allowed")
        named = validator.params.get("column") == column
        if validator.name == ValidatorName.ALLOWED_VALUES and named:
            return tuple(allowed) if isinstance(allowed, tuple) else ()
    mapped = table.columns[column].map
    return () if mapped is None else tuple(dict.fromkeys(mapped.values()))


# The kinds charted first, as a person asks first when things happened and
# what they cost
_FIRST_KINDS = (ColumnKind.EVENT_DATE, ColumnKind.MONEY_GBP)


def chartables_of(
    *, columns: Mapping[str, Column], primary_key: Sequence[str]
) -> tuple[Chartable, ...]:
    # An integer in bands, unless it identifies a row; a time over time; text
    # and truths by their commonest values, but for a primary key of one
    # column, each of whose values is one row's, and whose values take more
    # than a session has to count on the full price paid data. A float is
    # not yet charted, as a band's ends are whole numbers, nor a shape
    charted: list[Chartable] = []
    for name, column in columns.items():
        kind = _chart_kind(column=column)
        keyed = kind == ChartKind.COMMONEST and [name] == list(primary_key)
        if kind is not None and not keyed:
            charted.append(
                Chartable(
                    column=name, kind=kind, money=column.kind == ColumnKind.MONEY_GBP
                )
            )
    return tuple(
        sorted(charted, key=lambda each: columns[each.column].kind not in _FIRST_KINDS)
    )


def _chart_kind(*, column: Column) -> ChartKind | None:
    if column.dtype == DType.I64 and column.kind != ColumnKind.IDENTIFIER:
        return ChartKind.BANDS
    if column.dtype in {DType.DATE, DType.DATETIME}:
        return ChartKind.OVER_TIME
    if column.dtype in {DType.STR, DType.BOOL}:
        return ChartKind.COMMONEST
    return None


def _mapped(*, explorable: Explorable, columns: Mapping[str, Column]) -> Mapped | None:
    # By the first postcode, where the snapshot holds a lookup of them
    postcodes = [
        name for name, column in columns.items() if column.kind == ColumnKind.POSTCODE
    ]
    lookup = explorable.lookup
    if lookup is None or not postcodes:
        return None
    return Mapped(
        on=postcodes[0],
        lookup=lookup,
        places=Places(
            relation=relation_of(
                connection=explorable.connection,
                root=explorable.root,
                contents=(lookup.content,),
            ),
            key=lookup.on,
            latitude=lookup.latitude,
            longitude=lookup.longitude,
        ),
    )


def bands_of(
    *, relation: duckdb.DuckDBPyRelation, column: str, money: bool
) -> Bands | None:
    # From nothing, or the lowest value below it, to above all but the
    # highest hundredth, in bands a round width wide; None for no value
    held = quoted(column=column)
    [[lowest, high]] = fetched(
        relation=relation.aggregate(
            f"min({held}), quantile_disc({held}, {BANDED_SHARE})"
        )
    ).rows()
    if lowest is None:
        return None
    low = min(lowest, 0)
    width = round_width(at_least=(high - low) / BANDED)
    bottom = floor(low / width) * width
    return Bands(
        bottom=bottom,
        top=max(ceil(high / width) * width, bottom + width),
        width=width,
        written=pounds if money else whole,
    )


def round_width(*, at_least: float) -> int:
    # The narrowest of 1, 2 and 5 of a power of ten at least as wide
    scale = 1
    while True:
        for step in _STEPS:
            if step * scale >= at_least:
                return step * scale
        scale *= 10


def span_of(*, relation: duckdb.DuckDBPyRelation, column: str) -> Span | None:
    # None for no value
    held = quoted(column=column)
    [[first, last]] = fetched(
        relation=relation.aggregate(f"min({held})::DATE, max({held})::DATE")
    ).rows()
    if first is None:
        return None
    months = (last.year - first.year) * 12 + last.month - first.month + 1
    return Span.MONTH if months <= MONTHS_DRAWN else Span.YEAR


def charted_of(
    *, relation: duckdb.DuckDBPyRelation, chartable: Chartable, subtitle: str
) -> Charted:
    column = chartable.column
    if chartable.kind == ChartKind.BANDS:
        bands = bands_of(relation=relation, column=column, money=chartable.money)
        return Charted(
            chartable=chartable,
            chart=None
            if bands is None
            else brushable(
                chart=band_bars(
                    frame=histogram(relation=relation, column=column, bands=bands),
                    banded=Banded(
                        title=column,
                        band=f"{column} band",
                        unit=Unit.POUNDS if chartable.money else Unit.COUNT,
                    ),
                    measure=ROWS_COUNTED,
                    counted=ROWS_COUNTED,
                    titled=Titled(title=f"Rows by {column}", subtitle=subtitle),
                )
            ),
            bands=bands,
            span=None,
        )
    if chartable.kind == ChartKind.OVER_TIME:
        span = span_of(relation=relation, column=column)
        return Charted(
            chartable=chartable,
            chart=None
            if span is None
            else brushable(
                chart=period_bars(
                    frame=over_time(relation=relation, column=column, span=span),
                    period=PERIODS[span],
                    measure=ROWS_COUNTED,
                    titled=Titled(
                        title=f"Rows each {span} by {column}", subtitle=subtitle
                    ),
                )
            ),
            bands=None,
            span=span,
        )
    frame = commonest(relation=relation, column=column, shown=NAMED)
    return Charted(
        chartable=chartable,
        chart=category_bars(
            frame=frame.with_columns(series=pl.lit(ROWS_COUNTED.title)),
            category=column,
            series=(ROWS_COUNTED.title,),
            measure=ROWS_COUNTED,
            titled=Titled(title=f"The commonest values of {column}", subtitle=subtitle),
        ),
        bands=None,
        span=None,
    )


def brushed(
    *, charted: Charted, selected: Mapping[str, object]
) -> tuple[Condition, ...]:
    # What a brush across a chart asks of the rows; a chart of values is not
    # brushed
    column = charted.chartable.column
    if charted.bands is not None:
        return brushed_bands(selected=selected, column=column, bands=charted.bands)
    if charted.span is not None:
        return brushed_periods(selected=selected, column=column, span=charted.span)
    return ()


def drawn_of(*, relation: duckdb.DuckDBPyRelation, mapped: Mapped) -> Drawn:
    cells = gridded(
        relation=relation, on=mapped.on, places=mapped.places, degrees=DEGREES
    )
    lookup = mapped.lookup
    return Drawn(
        gridded=cells,
        chart=None
        if cells.frame.is_empty()
        else cell_map(
            frame=cells.frame,
            measure=ROWS_COUNTED,
            titled=Titled(
                title="Where the rows are",
                subtitle=(
                    f"Counted in cells {DEGREES} degrees a side, each row placed"
                    f" by its {mapped.on} in key {lookup.key} of {lookup.asset}"
                ),
            ),
        ),
    )
