import json
from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Literal

import altair as alt
import polars as pl

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.ui.areas import Area

# The look every dashboard's charts share. Text is in the inks, never in a
# series' colour, which a reader with weak colour vision may not tell apart
SURFACE = "#ffffff"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'
# The slots a chart's series take, in this order and never cycled: a series
# beyond the last folds into Other, so a colour always means one thing
CATEGORICAL = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac")
OTHER = "Other"
# One hue, light to dark, for a magnitude, as an area shaded by its count
SEQUENTIAL = ("#dceafb", "#a9cbf4", "#6fa6ea", "#257de0", "#1b5fae", "#123f75")
# Its steps at least 3:1 against the surface, for marks a few pixels across,
# with no outline and no table of their numbers, as a map's cells
SEQUENTIAL_MARKED = SEQUENTIAL[3:]
# Two hues either side of a grey that means no change, as a rise and a fall
DIVERGING = (
    "#123f75",
    "#257de0",
    "#a9cbf4",
    "#efefef",
    "#f9c3a3",
    "#f47230",
    "#9c3f0c",
)
# How long a chart is drawn, in pixels; it is as wide as the page. A map is
# longer, as England is, and a chart of bars across grows by a row a bar, so
# a long list grows the chart rather than squeezing its bars
HEIGHT = 260
MAP_HEIGHT = 420
BAR_ROW = 22
# The area in square pixels of a cell a map draws, small enough that cells
# a few kilometres apart across England and Wales do not overlap
CELL_SIZE = 9
# The name a brushable chart gives its brush
BRUSH = "brush"
# The entries a row of a legend holds where it wraps
LEGEND_COLUMNS = 3
# A scatter plot's points take at most this many hues, as more are not told
# apart where points overlap
SCATTER_HUES = 3
# The size of each panel of small multiples, which are drawn side by side
PANEL_WIDTH, PANEL_HEIGHT = 170, 110


class ChartError(Exception):
    pass


class Unit(StrEnum):
    # What a measure counts, which says how its axis and tooltip write it
    POUNDS = auto()
    COUNT = auto()
    SHARE = auto()
    # A share written to hundredths of a point, as a policy rate set in
    # quarter points is, so 5.25% is never written 5.3%
    FINE_SHARE = auto()
    # A measure written to a tenth, as years of life, deaths per 1,000, an
    # index or a credit gap are, the last as the BIS says to show it
    TENTHS = auto()
    # Percentage points written to hundredths, as the ONS gives what each
    # group of prices adds to a rate; never a share, which holds a fraction
    # of one
    POINTS = auto()


# d3's formats, with the pound as the currency the chart's locale gives. A
# share gives no precision, so Vega takes it from the step between ticks, and
# 0.5%, 1% and 1.5% are never all written 1%, nor 0.05% and 0.1% both 0.1%
_AXIS_FORMAT: Mapping[Unit, str] = {
    Unit.POUNDS: "$~s",
    Unit.COUNT: "~s",
    Unit.SHARE: "~%",
    Unit.FINE_SHARE: "~%",
    # Not ~s, which writes a half as 500m; with a precision, as without one
    # Vega picks one from the ticks and writes 200 as 2e+2
    Unit.TENTHS: ",.6~g",
    Unit.POINTS: ",.6~g",
}
_TOOLTIP_FORMAT: Mapping[Unit, str] = {
    Unit.POUNDS: "$,.0f",
    Unit.COUNT: ",.0f",
    Unit.SHARE: ".1%",
    Unit.FINE_SHARE: ".2%",
    Unit.TENTHS: ",.1f",
    Unit.POINTS: ",.2f",
}
# Months are shown as people write them
MONTH_FORMAT = "%B %Y"
# About how many ticks a measure's axis is labelled at
TICKS = 6
# A line with each of its points marked, large enough to point at
_MARKED = alt.MarkDef(type="line", point=alt.OverlayMarkDef(filled=True, size=64))


@dataclass(frozen=True, kw_only=True)
class Period:
    # The column of dates a chart over time runs along, each the first day of
    # its period, and how a tooltip names and writes one
    column: str
    title: str
    format: str


MONTH = Period(column="month", title="Month", format=MONTH_FORMAT)
QUARTER = Period(column="quarter", title="Quarter", format="Q%q %Y")


class AxisScale(StrEnum):
    # How a scatter plot spaces a measure: evenly, or by its logarithm, as
    # incomes that differ a hundredfold are
    LINEAR = auto()
    LOG = auto()


_SCALE_TYPE: Mapping[AxisScale, Literal["linear", "log"]] = {
    AxisScale.LINEAR: "linear",
    AxisScale.LOG: "log",
}


@dataclass(frozen=True, kw_only=True)
class Measure:
    # A column a chart plots, and how it is written
    column: str
    title: str
    unit: Unit


@dataclass(frozen=True, kw_only=True)
class Categories:
    # What a chart's categories are, as its axis names them, as the hour of
    # the day or the speed limit, and their order
    title: str
    order: tuple[str, ...]


@dataclass(frozen=True, kw_only=True)
class Banded:
    # What a histogram's bands are of, as its axis and its tooltip name them
    title: str
    band: str
    unit: Unit


PRICE_BANDS = Banded(title="Price paid", band="Price band", unit=Unit.POUNDS)


@dataclass(frozen=True, kw_only=True)
class Titled:
    title: str
    subtitle: str


def styled[C: alt.TopLevelMixin](*, chart: C) -> C:
    # Configured in the chart itself rather than by a theme altair keeps for
    # the whole process, so a chart looks the same wherever it is drawn
    return chart.configure(
        background=SURFACE,
        font=FONT,
        padding=8,
        locale={
            "number": {
                "decimal": ".",
                "thousands": ",",
                "grouping": [3],
                "currency": ["£", ""],
            }
        },
        view={"stroke": None},
        axis={
            "gridColor": GRID,
            "domainColor": AXIS,
            "tickColor": AXIS,
            "labelColor": INK_2,
            "titleColor": INK_2,
            "titleFontWeight": "normal",
            "labelFontSize": 11,
            "titleFontSize": 11,
        },
        axisX={"grid": False},
        legend={
            "orient": "top",
            "labelColor": INK_2,
            "titleColor": INK_2,
            "labelFontSize": 11,
        },
        title={
            "anchor": "start",
            "color": INK,
            "subtitleColor": INK_2,
            "fontSize": 14,
            "fontWeight": 600,
            "subtitleFontSize": 12,
            "offset": 12,
        },
        line={"strokeWidth": 2, "strokeCap": "round", "strokeJoin": "round"},
        bar={"cornerRadiusEnd": 4},
    )


def series_scale(*, series: Sequence[str]) -> alt.Scale:
    # Every series the chart could show, in a fixed order, so one a filter
    # leaves out does not repaint the rest
    if len(series) > len(CATEGORICAL):
        msg = (
            f"{len(series)} series, but a chart has {len(CATEGORICAL)} colours:"
            f" fold the rest into {OTHER} first"
        )
        raise ChartError(msg)
    return alt.Scale(domain=list(series), range=list(CATEGORICAL[: len(series)]))


def axis_of(*, measure: Measure) -> alt.Axis:
    return alt.Axis(format=_AXIS_FORMAT[measure.unit], tickCount=TICKS)


def tooltip_of(*, measure: Measure) -> alt.Tooltip:
    return alt.Tooltip(
        f"{measure.column}:Q", title=measure.title, format=_TOOLTIP_FORMAT[measure.unit]
    )


def monthly_lines(
    *,
    frame: pl.DataFrame,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw one line per series by month, on one axis, from frame's columns.

    frame has month, series and the measure's column. A tooltip lists every
    series at the month the pointer is nearest, so no line has to be hit.
    """
    nearest = alt.selection_point(
        nearest=True,
        on="pointermove",
        fields=["month"],
        empty=False,
        clear="pointerout",
    )
    month = alt.X("month:T", title=None)
    lines = alt.Chart(frame, mark=alt.MarkDef(type="line")).encode(
        x=month,
        y=_y(measure=measure),
        color=_colour(series=series),
        tooltip=[
            _when(period=MONTH),
            alt.Tooltip("series:N", title="Series"),
            tooltip_of(measure=measure),
        ],
    )
    # One rule a month across every series, wide and unseen, which the
    # pointer finds the nearest of. Each series pivots into a column named by
    # its place, as a name holding a quote or a dot is not a field Vega reads
    places = {name: f"series_{place}" for place, name in enumerate(series)}
    hit = (
        alt.Chart(
            frame.with_columns(place=pl.col("series").replace_strict(places)),
            mark=alt.MarkDef(type="rule", strokeWidth=8, opacity=0),
        )
        .transform_pivot("place", value=measure.column, groupby=["month"])
        .encode(
            x=month,
            tooltip=[
                _when(period=MONTH),
                *(
                    tooltip_of(
                        measure=Measure(
                            column=places[name], title=name, unit=measure.unit
                        )
                    )
                    for name in series
                ),
            ],
        )
        .add_params(nearest)
    )
    rule = (
        alt.Chart(frame, mark=alt.MarkDef(type="rule", color=AXIS, strokeWidth=1))
        .encode(x=month)
        .transform_filter(nearest)
    )
    return _framed(chart=alt.LayerChart(layer=[lines, rule, hit]), titled=titled)


def yearly_lines(
    *,
    frame: pl.DataFrame,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> alt.TopLevelMixin:
    # A point a year, each marked, with a tooltip of its own
    chart = alt.Chart(frame, mark=_MARKED).encode(
        # A number, so a long run of years is labelled every few, not each
        x=alt.X(
            "year:Q",
            title=None,
            scale=alt.Scale(zero=False, nice=False),
            axis=alt.Axis(format="d", tickMinStep=1),
        ),
        y=_y(measure=measure),
        color=_colour(series=series),
        tooltip=[
            alt.Tooltip("year:Q", title="Year", format="d"),
            alt.Tooltip("series:N", title="Series"),
            tooltip_of(measure=measure),
        ],
    )
    return _framed(chart=chart, titled=titled)


def ordered_lines(
    *,
    frame: pl.DataFrame,
    categories: Categories,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw one line per series across categories in order, each point marked.

    frame has category, one of the categories, series and the measure's column.
    """
    across = categories.title
    category = alt.X(
        "category:O",
        sort=list(categories.order),
        title=across,
        axis=alt.Axis(labelAngle=0),
    )
    chart = alt.Chart(frame, mark=_MARKED).encode(
        x=category,
        y=_y(measure=measure),
        color=_colour(series=series),
        tooltip=[
            alt.Tooltip("category:O", title=across),
            alt.Tooltip("series:N", title="Series"),
            tooltip_of(measure=measure),
        ],
    )
    return _framed(chart=chart, titled=titled)


def band_bars(
    *,
    frame: pl.DataFrame,
    banded: Banded,
    measure: Measure,
    counted: Measure,
    titled: Titled,
) -> alt.Chart | alt.LayerChart:
    """Draw a bar per band, from its bottom to its top, as a histogram.

    frame has band_bottom, band_top, the band's label as band, and the
    columns of the measure drawn and of what it counts.
    """
    # Square ended, as the bars of a histogram touch
    mark = alt.MarkDef(type="bar", color=CATEGORICAL[0], cornerRadiusEnd=0)
    chart = alt.Chart(frame, mark=mark).encode(
        x=alt.X(
            "band_bottom:Q",
            bin="binned",
            title=banded.title,
            axis=alt.Axis(format=_AXIS_FORMAT[banded.unit]),
        ),
        x2="band_top:Q",
        y=_y(measure=measure),
        tooltip=[
            alt.Tooltip("band:N", title=banded.band),
            tooltip_of(measure=counted),
            tooltip_of(measure=measure),
        ],
    )
    return _framed(chart=chart, titled=titled)


def period_bars(
    *, frame: pl.DataFrame, period: Period, measure: Measure, titled: Titled
) -> alt.Chart | alt.LayerChart:
    """Draw a bar for each period, from its start to the start of the next.

    frame has the period's column of starts, end, and the measure's column.
    """
    # Square ended, as the bars of a histogram touch
    mark = alt.MarkDef(type="bar", color=CATEGORICAL[0], cornerRadiusEnd=0)
    chart = alt.Chart(frame, mark=mark).encode(
        x=alt.X(f"{period.column}:T", title=None),
        x2="end:T",
        y=_y(measure=measure),
        tooltip=[_when(period=period), tooltip_of(measure=measure)],
    )
    return _framed(chart=chart, titled=titled)


def brushable[C: alt.TopLevelMixin](*, chart: C) -> C:
    # A brush across, whose span mo.ui.altair_chart gives back by the name
    # BRUSH, so a page can filter its other views by what is brushed
    return chart.add_params(alt.selection_interval(name=BRUSH, encodings=["x"]))


def cell_map(
    *, frame: pl.DataFrame, measure: Measure, titled: Titled
) -> alt.TopLevelMixin:
    """Draw a square at each cell of a grid, shaded by its value.

    frame has each cell's middle as latitude and longitude, and the
    measure's column.
    """
    # On quantiles of the cells, as a few cells in a city hold a hundred
    # times what most do, and a scale from zero would shade the rest alike;
    # in the steps that stand out from the surface, as the lighter do not
    chart = alt.Chart(
        frame,
        mark=alt.MarkDef(type="square", size=CELL_SIZE, opacity=1),
        projection=alt.Projection(type="mercator"),
    ).encode(
        longitude="longitude:Q",
        latitude="latitude:Q",
        color=alt.Color(
            f"{measure.column}:Q",
            scale=alt.Scale(type="quantile", range=list(SEQUENTIAL_MARKED)),
            title=measure.title,
            legend=alt.Legend(format=_AXIS_FORMAT[measure.unit]),
        ),
        tooltip=[
            alt.Tooltip("latitude:Q", title="Latitude", format=".3f"),
            alt.Tooltip("longitude:Q", title="Longitude", format=".3f"),
            tooltip_of(measure=measure),
        ],
    )
    return styled(
        chart=chart.properties(
            title=alt.Title(titled.title, subtitle=titled.subtitle),
            height=MAP_HEIGHT,
            width="container",
        )
    )


def category_bars(
    *,
    frame: pl.DataFrame,
    category: str,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> alt.Chart | alt.LayerChart:
    """Draw a bar across for each category, in frame's order, stacked by series.

    frame has category, series and the measure's column; category names what
    the categories are. A bar below zero is drawn left of the axis.
    """
    # Square ended when stacked, as a segment's end meets the next one's,
    # rounded as every bar is otherwise; a series named only where there are two
    stacked = len(series) > 1
    mark = alt.MarkDef(type="bar", cornerRadiusEnd=0 if stacked else alt.Undefined)
    # Wrapped, as the categories' labels leave a stack's legend less room
    colour = _colour(series=series)
    chart = alt.Chart(frame, mark=mark).encode(
        y=alt.Y(
            "category:N",
            title=None,
            sort=frame["category"].unique(maintain_order=True).to_list(),
            axis=alt.Axis(labelLimit=240),
        ),
        x=_x(measure=measure),
        color=colour.legend(columns=LEGEND_COLUMNS) if stacked else colour,
        tooltip=[
            alt.Tooltip("category:N", title=category),
            *([alt.Tooltip("series:N", title="Series")] if stacked else []),
            tooltip_of(measure=measure),
        ],
    )
    return _rowed(chart=chart, titled=titled)


def area_map(
    *, areas: Sequence[Area], frame: pl.DataFrame, measure: Measure, titled: Titled
) -> alt.TopLevelMixin:
    """Draw each area shaded by its value in frame, on one sequential hue.

    frame has the area's code as code and the measure's column. An area it
    gives no value is drawn in grey beneath, named, so a gap is not a value.
    """
    values = dict(zip(frame["code"], frame[measure.column], strict=True))
    features = [
        _feature(area=area, column=measure.column, value=values.get(area.code))
        for area in areas
    ]
    valued = [
        _feature(area=area, column=measure.column, value=values[area.code])
        for area in areas
        if values.get(area.code) is not None
    ]
    projection = alt.Projection(type="mercator")
    named = alt.Tooltip("properties.name:N", title="Area")
    outlines = alt.Chart(
        alt.InlineData(values=features),
        mark=alt.MarkDef(type="geoshape", fill=GRID, stroke=SURFACE, strokeWidth=1),
        projection=projection,
    ).encode(tooltip=[named])
    shaded = alt.Chart(
        alt.InlineData(values=valued),
        mark=alt.MarkDef(type="geoshape", stroke=SURFACE, strokeWidth=1),
        projection=projection,
    ).encode(
        color=alt.Color(
            f"properties.{measure.column}:Q",
            # From zero, as a magnitude is, which also gives one value a
            # scale to be shaded on
            scale=alt.Scale(type="quantize", range=list(SEQUENTIAL), zero=True),
            title=measure.title,
            legend=alt.Legend(format=_AXIS_FORMAT[measure.unit]),
        ),
        tooltip=[
            named,
            alt.Tooltip(
                f"properties.{measure.column}:Q",
                title=measure.title,
                format=_TOOLTIP_FORMAT[measure.unit],
            ),
        ],
    )
    return styled(
        chart=alt.LayerChart(layer=[outlines, shaded]).properties(
            title=alt.Title(titled.title, subtitle=titled.subtitle),
            height=MAP_HEIGHT,
            width="container",
        )
    )


def scatter(  # noqa: PLR0913 - the measures a point is drawn by, and its groups
    *,
    frame: pl.DataFrame,
    x: Measure,
    x_scale: AxisScale,
    y: Measure,
    size: Measure,
    groups: Sequence[str],
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw a point a row, x against y, sized by size and coloured by group.

    frame has name, group and the measures' columns. The groups are drawn in
    their order, so a point picked out is drawn over the rest.
    """
    if len(groups) > SCATTER_HUES:
        msg = (
            f"{len(groups)} groups, but a scatter plot has {SCATTER_HUES} hues:"
            f" fold the rest into {OTHER} first"
        )
        raise ChartError(msg)
    mark = alt.MarkDef(type="circle", opacity=0.75, stroke=SURFACE, strokeWidth=0.5)
    # The last group drawn last, on top, by its place in the groups
    chart = (
        alt.Chart(frame, mark=mark)
        .transform_calculate(drawn=_place_in(field="group", names=groups))
        .encode(
            x=alt.X(
                f"{x.column}:Q",
                title=x.title,
                scale=alt.Scale(type=_SCALE_TYPE[x_scale], zero=False, nice=False),
                axis=axis_of(measure=x),
            ),
            y=alt.Y(
                f"{y.column}:Q",
                title=y.title,
                scale=alt.Scale(zero=False),
                axis=axis_of(measure=y),
            ),
            size=alt.Size(f"{size.column}:Q", title=size.title, legend=None),
            color=alt.Color(
                "group:N",
                scale=series_scale(series=groups),
                sort=list(groups),
                title=None,
                legend=alt.Legend() if len(groups) > 1 else None,
            ),
            order=alt.Order("drawn:Q"),
            tooltip=[
                alt.Tooltip("name:N", title="Name"),
                tooltip_of(measure=x),
                tooltip_of(measure=y),
                tooltip_of(measure=size),
            ],
        )
    )
    return _framed(chart=chart, titled=titled)


@dataclass(frozen=True, kw_only=True)
class Reference:
    # A value a chart marks with a line across it, such as a target, named
    value: float
    label: str


def ranked_bars(
    *,
    frame: pl.DataFrame,
    measure: Measure,
    reference: Reference | None,
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw a bar a row, by name, from the largest value down, from zero.

    frame has name and the measure's column; a reference, where given, is a
    rule across every bar, as a target is.
    """
    bars = alt.Chart(frame, mark=alt.MarkDef(type="bar", color=CATEGORICAL[0])).encode(
        x=_x(measure=measure),
        y=alt.Y("name:N", title=None, sort="-x"),
        tooltip=[alt.Tooltip("name:N", title="Name"), tooltip_of(measure=measure)],
    )
    layers: list[alt.Chart] = [bars]
    if reference is not None:
        marked = alt.InlineData(
            values=[{"value": reference.value, "label": reference.label}]
        )
        layers.append(
            alt.Chart(
                marked, mark=alt.MarkDef(type="rule", color=INK, strokeDash=[4, 3])
            ).encode(
                x="value:Q",
                tooltip=[
                    alt.Tooltip("label:N", title="Marked"),
                    alt.Tooltip(
                        "value:Q",
                        title=measure.title,
                        format=_TOOLTIP_FORMAT[measure.unit],
                    ),
                ],
            )
        )
    return _rowed(chart=alt.LayerChart(layer=layers), titled=titled)


def small_multiples(
    *,
    frame: pl.DataFrame,
    measure: Measure,
    period: Period,
    columns: int,
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw a small line chart per series, side by side, on one shared axis.

    frame has the period's column, series and the measure's column. Each
    panel is named by its series, so one hue does for all.
    """
    line = alt.Chart(frame, mark=alt.MarkDef(type="line", color=CATEGORICAL[0])).encode(
        x=alt.X(f"{period.column}:T", title=None, axis=alt.Axis(tickCount=4)),
        y=_y(measure=measure),
        tooltip=[
            _when(period=period),
            alt.Tooltip("series:N", title="Series"),
            tooltip_of(measure=measure),
        ],
    )
    return styled(
        chart=line.properties(width=PANEL_WIDTH, height=PANEL_HEIGHT)
        .facet(facet=alt.Facet("series:N", title=None), columns=columns)
        .properties(title=alt.Title(titled.title, subtitle=titled.subtitle))
    )


def monthly_bars(
    *,
    frame: pl.DataFrame,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw each month's bar, its series stacked, the negative ones below zero.

    frame has month, series and the measure's column, as each part of a
    whole, such as what each group of prices adds to inflation.
    """
    month = alt.X("yearmonth(month):T", title=None)
    # Square ended, as each part of a bar meets the next
    chart = (
        alt.Chart(frame, mark=alt.MarkDef(type="bar", cornerRadiusEnd=0))
        .encode(
            x=month,
            y=_y(measure=measure),
            color=_colour(series=series),
            order=alt.Order("series_order:Q"),
            tooltip=[
                _when(period=MONTH),
                alt.Tooltip("series:N", title="Series"),
                tooltip_of(measure=measure),
            ],
        )
        .transform_calculate(
            # Stacked in the order of the series, the first nearest zero
            series_order=_place_in(field="series", names=series)
        )
    )
    return _framed(chart=chart, titled=titled)


def paired_lines(
    *,
    frame: pl.DataFrame,
    series: Sequence[str],
    x: Measure,
    y: Measure,
    titled: Titled,
) -> alt.TopLevelMixin:
    """Draw one measure against another, each series a line through its months.

    frame has month, series and both measures' columns; each point is a
    month, joined to the next in time, so the path a series took is drawn.
    """
    mark = alt.MarkDef(type="line", point=alt.OverlayMarkDef(filled=True, size=24))
    chart = alt.Chart(frame, mark=mark).encode(
        x=alt.X(
            f"{x.column}:Q",
            title=x.title,
            axis=axis_of(measure=x),
            scale=alt.Scale(zero=False),
        ),
        y=alt.Y(
            f"{y.column}:Q",
            title=y.title,
            axis=axis_of(measure=y),
            scale=alt.Scale(zero=False),
        ),
        color=_colour(series=series),
        order=alt.Order("month:T"),
        tooltip=[
            _when(period=MONTH),
            alt.Tooltip("series:N", title="Series"),
            tooltip_of(measure=x),
            tooltip_of(measure=y),
        ],
    )
    return _framed(chart=chart, titled=titled)


def _feature(*, area: Area, column: str, value: float | None) -> dict[str, object]:
    return {
        "type": "Feature",
        "geometry": area.geometry,
        "properties": {"code": area.code, "name": area.name, column: value},
    }


def _y(*, measure: Measure) -> alt.Y:
    return alt.Y(
        f"{measure.column}:Q", title=measure.title, axis=axis_of(measure=measure)
    )


def _x(*, measure: Measure) -> alt.X:
    # Gridded, as a time axis across is not, so a bar's length can be read
    return alt.X(
        f"{measure.column}:Q",
        title=measure.title,
        axis=alt.Axis(format=_AXIS_FORMAT[measure.unit], tickCount=TICKS, grid=True),
    )


def _colour(*, series: Sequence[str]) -> alt.Color:
    # A legend names the series once there are two
    return alt.Color(
        "series:N",
        scale=series_scale(series=series),
        sort=list(series),
        title=None,
        legend=alt.Legend() if len(series) > 1 else None,
    )


def _when(*, period: Period) -> alt.Tooltip:
    return alt.Tooltip(f"{period.column}:T", title=period.title, format=period.format)


def _place_in(*, field: str, names: Sequence[str]) -> str:
    # Each row's place among names, the first 0, as Vega works it out; the
    # names written as JSON, so a quote in one is read as part of it
    return f"indexof({json.dumps(list(names))}, datum.{field})"


def _framed(
    *, chart: alt.Chart | alt.LayerChart, titled: Titled
) -> alt.Chart | alt.LayerChart:
    return styled(
        chart=chart.properties(
            title=alt.Title(titled.title, subtitle=titled.subtitle),
            height=HEIGHT,
            width="container",
        )
    )


def _rowed(
    *, chart: alt.Chart | alt.LayerChart, titled: Titled
) -> alt.Chart | alt.LayerChart:
    # As _framed, a row a bar tall
    return styled(
        chart=chart.properties(
            title=alt.Title(titled.title, subtitle=titled.subtitle),
            height=alt.Step(BAR_ROW),
            width="container",
        )
    )
