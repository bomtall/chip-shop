import json
from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING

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
# longer, as England is, and a chart of bars across grows by a row a bar
HEIGHT = 260
MAP_HEIGHT = 420
BAR_ROW = 22
# The entries a row of a legend holds where it wraps
LEGEND_COLUMNS = 3


class ChartError(Exception):
    pass


class Unit(StrEnum):
    # What a measure counts, which says how its axis and tooltip write it
    POUNDS = auto()
    COUNT = auto()
    SHARE = auto()
    # A number written to a tenth, as an index
    DECIMAL = auto()
    # Percentage points written to hundredths, as the ONS gives what each
    # group of prices adds to a rate
    POINTS = auto()


# d3's formats, with the pound as the currency the chart's locale gives. A
# share gives no precision, so Vega takes it from the step between ticks, and
# 0.5%, 1% and 1.5% are never all written 1%, nor 0.05% and 0.1% both 0.1%
_AXIS_FORMAT: Mapping[Unit, str] = {
    Unit.POUNDS: "$~s",
    Unit.COUNT: "~s",
    Unit.SHARE: "~%",
    Unit.DECIMAL: "~f",
    Unit.POINTS: "~f",
}
_TOOLTIP_FORMAT: Mapping[Unit, str] = {
    Unit.POUNDS: "$,.0f",
    Unit.COUNT: ",.0f",
    Unit.SHARE: ".1%",
    Unit.DECIMAL: ".1f",
    Unit.POINTS: ".2f",
}
# Months are shown as people write them
MONTH_FORMAT = "%B %Y"
# About how many ticks a measure's axis is labelled at
TICKS = 6
# A line with each of its points marked, large enough to point at
_MARKED = alt.MarkDef(type="line", point=alt.OverlayMarkDef(filled=True, size=64))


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
class Titled:
    title: str
    subtitle: str


def styled(*, chart: alt.TopLevelMixin) -> alt.TopLevelMixin:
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
            alt.Tooltip("month:T", title="Month", format=MONTH_FORMAT),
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
                alt.Tooltip("month:T", title="Month", format=MONTH_FORMAT),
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
    *, frame: pl.DataFrame, measure: Measure, counted: Measure, titled: Titled
) -> alt.TopLevelMixin:
    """Draw a bar per price band, from its bottom to its top, as a histogram.

    frame has band_bottom, band_top, the band's label as band, and the
    columns of the measure drawn and of what it counts.
    """
    # Square ended, as the bars of a histogram touch
    mark = alt.MarkDef(type="bar", color=CATEGORICAL[0], cornerRadiusEnd=0)
    chart = alt.Chart(frame, mark=mark).encode(
        x=alt.X(
            "band_bottom:Q",
            bin="binned",
            title="Price paid",
            axis=alt.Axis(format=_AXIS_FORMAT[Unit.POUNDS]),
        ),
        x2="band_top:Q",
        y=_y(measure=measure),
        tooltip=[
            alt.Tooltip("band:N", title="Price band"),
            tooltip_of(measure=counted),
            tooltip_of(measure=measure),
        ],
    )
    return _framed(chart=chart, titled=titled)


def category_bars(
    *,
    frame: pl.DataFrame,
    category: str,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> alt.TopLevelMixin:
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
    return styled(
        chart=chart.properties(
            title=alt.Title(titled.title, subtitle=titled.subtitle),
            height=alt.Step(BAR_ROW),
            width="container",
        )
    )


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


def _framed(*, chart: alt.Chart | alt.LayerChart, titled: Titled) -> alt.TopLevelMixin:
    return styled(
        chart=chart.properties(
            title=alt.Title(titled.title, subtitle=titled.subtitle),
            height=HEIGHT,
            width="container",
        )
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
                alt.Tooltip("month:T", title="Month", format=MONTH_FORMAT),
                alt.Tooltip("series:N", title="Series"),
                tooltip_of(measure=measure),
            ],
        )
        .transform_calculate(
            # Stacked in the order of the series, the first nearest zero
            series_order=f"indexof({json.dumps(list(series))}, datum.series)"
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
            alt.Tooltip("month:T", title="Month", format=MONTH_FORMAT),
            alt.Tooltip("series:N", title="Series"),
            tooltip_of(measure=x),
            tooltip_of(measure=y),
        ],
    )
    return _framed(chart=chart, titled=titled)
