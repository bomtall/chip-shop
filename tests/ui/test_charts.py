from datetime import date
from typing import Any

import polars as pl
import pytest

from fryer.ui.areas import Area
from fryer.ui.charts import (
    BAR_ROW,
    BRUSH,
    CATEGORICAL,
    DIVERGING,
    FONT,
    GRID,
    INK,
    LEGEND_COLUMNS,
    MONTH_FORMAT,
    OTHER,
    PRICE_BANDS,
    QUARTER,
    SEQUENTIAL,
    SEQUENTIAL_MARKED,
    SURFACE,
    AxisScale,
    Categories,
    ChartError,
    Measure,
    Period,
    Reference,
    Titled,
    Unit,
    area_map,
    band_bars,
    brushable,
    category_bars,
    cell_map,
    monthly_bars,
    monthly_lines,
    ordered_lines,
    paired_lines,
    period_bars,
    ranked_bars,
    scatter,
    series_scale,
    small_multiples,
    yearly_lines,
)

PRICE = Measure(column="price", title="Price", unit=Unit.POUNDS)
SALES = Measure(column="sales", title="Sales", unit=Unit.COUNT)
SHARE = Measure(column="share", title="Share", unit=Unit.SHARE)
TITLED = Titled(title="A chart", subtitle="Of synthetic numbers")
ROWS = Measure(column="rows", title="Rows", unit=Unit.COUNT)
MONTHLY = pl.DataFrame(
    {
        "month": [date(2024, 1, 1), date(2024, 1, 1), date(2024, 2, 1)],
        "series": ["Flats", "Houses", "Flats"],
        "price": [100_000.0, 250_000.0, 110_000.0],
    }
)
YEARLY = pl.DataFrame(
    {"year": [2023, 2024], "series": ["London"] * 2, "price": [500_000, 530_000]}
)
# Out of their order, as a frame may hold them
LIMITS = pl.DataFrame(
    {
        "category": ["30 mph", "20 mph", "30 mph"],
        "series": ["Rural", "Urban", "Urban"],
        "share": [0.02, 0.01, 0.015],
    }
)
BANDS = pl.DataFrame(
    {
        "band_bottom": [245_000, 250_000],
        "band_top": [250_000, 255_000],
        "band": ["£245,001 to £250,000", "£250,001 to £255,000"],
        "sales": [40, 4],
        "share": [0.9, 0.1],
    }
)


def _layers(*, spec: dict[str, Any]) -> list[dict[str, Any]]:
    return spec["layer"]


def test_the_owners_palette_is_kept_in_its_order() -> None:
    assert CATEGORICAL == ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac")
    assert SEQUENTIAL[3] == CATEGORICAL[0]


def _luminance(*, colour: str) -> float:
    # WCAG's relative luminance of a colour written #rrggbb
    channels = [int(colour[each : each + 2], 16) / 255 for each in (1, 3, 5)]
    linear = [
        each / 12.92 if each <= 0.04045 else ((each + 0.055) / 1.055) ** 2.4  # noqa: PLR2004 - WCAG's constants
        for each in channels
    ]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def test_the_steps_of_a_mark_with_no_outline_stand_out_from_the_surface() -> None:
    surface = _luminance(colour=SURFACE)

    contrasts = [
        (surface + 0.05) / (_luminance(colour=each) + 0.05)
        for each in SEQUENTIAL_MARKED
    ]

    assert min(contrasts) >= 3  # noqa: PLR2004 - WCAG's contrast for a mark
    assert SEQUENTIAL[-len(SEQUENTIAL_MARKED) :] == SEQUENTIAL_MARKED


def test_a_diverging_scale_has_a_grey_between_two_arms_of_one_length() -> None:
    middle = len(DIVERGING) // 2
    grey = DIVERGING[middle].removeprefix("#")

    assert len(DIVERGING) % 2 == 1
    assert grey[0:2] == grey[2:4] == grey[4:6]


def test_each_series_takes_the_next_slot_and_never_a_cycled_one() -> None:
    scale = series_scale(series=["Flats", "Houses"]).to_dict()

    assert scale == {"domain": ["Flats", "Houses"], "range": list(CATEGORICAL[:2])}


def test_a_series_beyond_the_slots_is_refused_until_folded() -> None:
    with pytest.raises(ChartError) as raised:
        series_scale(series=[f"Series {n}" for n in range(6)])

    assert f"fold the rest into {OTHER} first" in str(raised.value)


def test_a_chart_is_styled_in_its_own_spec() -> None:
    config = monthly_lines(
        frame=MONTHLY, series=["Flats", "Houses"], measure=PRICE, titled=TITLED
    ).to_dict()["config"]

    assert config["font"] == FONT
    assert config["title"]["color"] == INK
    # Pounds, as the formats' currency writes them
    assert config["locale"]["number"]["currency"] == ["£", ""]


def test_monthly_lines_have_one_axis_a_legend_and_a_tooltip_on_every_mark() -> None:
    spec = monthly_lines(
        frame=MONTHLY, series=["Flats", "Houses"], measure=PRICE, titled=TITLED
    ).to_dict()

    lines, rule, hit = _layers(spec=spec)
    assert lines["encoding"]["y"]["field"] == "price"
    assert lines["encoding"]["y"]["axis"]["format"] == "$~s"
    assert lines["encoding"]["color"]["legend"] == {}
    assert [each["field"] for each in lines["encoding"]["tooltip"]] == [
        "month",
        "series",
        "price",
    ]
    # The pointer's month lists every series, the one it is nearest drawn
    assert [each["title"] for each in hit["encoding"]["tooltip"]] == [
        "Month",
        "Flats",
        "Houses",
    ]
    assert "y" not in hit["encoding"]
    # Kept at the top, as altair keeps a layer's parameters
    [nearest] = spec["params"]
    assert nearest["select"]["nearest"]
    assert rule["transform"] == [{"filter": {"param": nearest["name"], "empty": False}}]
    assert spec["title"] == {"text": "A chart", "subtitle": "Of synthetic numbers"}


def test_a_series_named_with_a_quote_or_a_dot_is_read_by_its_place() -> None:
    names = {"Flats": "Women's pay", "Houses": "St. Albans"}
    spec = monthly_lines(
        frame=MONTHLY.with_columns(pl.col("series").replace_strict(names)),
        series=list(names.values()),
        measure=PRICE,
        titled=TITLED,
    ).to_dict()

    hit = _layers(spec=spec)[2]
    [pivot] = hit["transform"]
    assert pivot["pivot"] == "place"
    assert [each["field"] for each in hit["encoding"]["tooltip"]] == [
        "month",
        "series_0",
        "series_1",
    ]
    assert [each["title"] for each in hit["encoding"]["tooltip"][1:]] == [
        "Women's pay",
        "St. Albans",
    ]


def test_one_series_needs_no_legend() -> None:
    spec = monthly_lines(
        frame=MONTHLY.filter(series="Flats"),
        series=["Flats"],
        measure=PRICE,
        titled=TITLED,
    ).to_dict()

    lines = _layers(spec=spec)[0]
    assert lines["encoding"]["color"]["legend"] is None


def test_yearly_lines_mark_each_year() -> None:
    spec = yearly_lines(
        frame=YEARLY, series=["London"], measure=PRICE, titled=TITLED
    ).to_dict()

    assert spec["mark"]["point"] == {"filled": True, "size": 64}
    assert spec["encoding"]["x"]["axis"]["format"] == "d"
    assert [each["field"] for each in spec["encoding"]["tooltip"]] == [
        "year",
        "series",
        "price",
    ]


def test_ordered_lines_keep_the_categories_in_the_order_given() -> None:
    spec = ordered_lines(
        frame=LIMITS,
        categories=Categories(title="Speed limit", order=("20 mph", "30 mph")),
        series=["Urban", "Rural"],
        measure=SHARE,
        titled=TITLED,
    ).to_dict()

    encoding = spec["encoding"]
    assert spec["mark"]["point"] == {"filled": True, "size": 64}
    assert (encoding["x"]["sort"], encoding["x"]["title"]) == (
        ["20 mph", "30 mph"],
        "Speed limit",
    )
    assert encoding["color"]["scale"]["domain"] == ["Urban", "Rural"]
    assert encoding["y"]["axis"]["format"] == "~%"
    assert [(each["title"], each.get("format")) for each in encoding["tooltip"]] == [
        ("Speed limit", None),
        ("Series", None),
        ("Share", ".1%"),
    ]


def test_band_bars_span_each_band_and_tell_its_count_and_share() -> None:
    spec = band_bars(
        frame=BANDS, banded=PRICE_BANDS, measure=SHARE, counted=SALES, titled=TITLED
    ).to_dict()

    encoding = spec["encoding"]
    assert (encoding["x"]["field"], encoding["x2"]["field"]) == (
        "band_bottom",
        "band_top",
    )
    # No precision, which Vega takes from the step between ticks
    assert encoding["y"]["axis"]["format"] == "~%"
    assert [(each["field"], each.get("format")) for each in encoding["tooltip"]] == [
        ("band", None),
        ("sales", ",.0f"),
        ("share", ".1%"),
    ]


def _values(*, spec: dict[str, Any], layer: dict[str, Any]) -> list[dict[str, Any]]:
    # altair keeps a layer's data by name, once, at the top
    return spec["datasets"][layer["data"]["name"]]


def _area(*, code: str, left: float) -> Area:
    ring = [[left, 50.0], [left + 1, 50.0], [left + 1, 51.0], [left, 50.0]]
    return Area(
        code=code,
        name=f"Synthetic {code}",
        geometry={"type": "Polygon", "coordinates": [ring]},
    )


def test_an_area_map_shades_the_areas_valued_over_grey_outlines_of_all() -> None:
    areas = [_area(code="Q1", left=0.0), _area(code="Q2", left=2.0)]
    frame = pl.DataFrame({"code": ["Q1"], "median": [250_000]})

    spec = area_map(
        areas=areas,
        frame=frame,
        measure=Measure(column="median", title="Median price", unit=Unit.POUNDS),
        titled=TITLED,
    ).to_dict()

    outlines, shaded = _layers(spec=spec)
    assert outlines["mark"]["fill"] == GRID
    assert [each["properties"] for each in _values(spec=spec, layer=outlines)] == [
        {"code": "Q1", "name": "Synthetic Q1", "median": 250_000},
        {"code": "Q2", "name": "Synthetic Q2", "median": None},
    ]
    assert [each["field"] for each in outlines["encoding"]["tooltip"]] == [
        "properties.name"
    ]
    assert [
        each["properties"]["code"] for each in _values(spec=spec, layer=shaded)
    ] == ["Q1"]
    colour = shaded["encoding"]["color"]
    assert colour["scale"]["range"] == list(SEQUENTIAL)
    assert colour["legend"]["format"] == "$~s"
    assert [each["field"] for each in shaded["encoding"]["tooltip"]] == [
        "properties.name",
        "properties.median",
    ]
    assert shaded["projection"] == {"type": "mercator"}


def test_category_bars_run_across_in_the_frame_s_order() -> None:
    frame = pl.DataFrame(
        {"category": ["Second", "First"], "series": ["Sales"] * 2, "sales": [9, -2]}
    )

    spec = category_bars(
        frame=frame, category="Region", series=["Sales"], measure=SALES, titled=TITLED
    ).to_dict()

    encoding = spec["encoding"]
    assert encoding["y"]["sort"] == ["Second", "First"]
    assert encoding["x"]["field"] == "sales"
    assert encoding["x"]["axis"] == {"format": "~s", "grid": True, "tickCount": 6}
    assert encoding["color"]["legend"] is None
    assert spec["mark"] == {"type": "bar"}
    assert spec["height"] == {"step": BAR_ROW}
    assert [(each["field"], each["title"]) for each in encoding["tooltip"]] == [
        ("category", "Region"),
        ("sales", "Sales"),
    ]


def test_category_bars_stack_their_series_square_ended_with_a_legend() -> None:
    frame = pl.DataFrame(
        {
            "category": ["Burglary", "Burglary"],
            "series": ["Charged", "Not charged"],
            "share": [0.25, 0.75],
        }
    )

    spec = category_bars(
        frame=frame,
        category="Crime type",
        series=["Charged", "Not charged"],
        measure=SHARE,
        titled=TITLED,
    ).to_dict()

    assert spec["mark"]["cornerRadiusEnd"] == 0
    assert spec["encoding"]["color"]["legend"] == {"columns": LEGEND_COLUMNS}
    assert [each["field"] for each in spec["encoding"]["tooltip"]] == [
        "category",
        "series",
        "share",
    ]


RATE = Measure(column="rate", title="Rate", unit=Unit.SHARE)
POINTS = Measure(column="points", title="Points", unit=Unit.POINTS)
PARTS = pl.DataFrame(
    {
        "month": [date(2024, 1, 1)] * 2 + [date(2024, 2, 1)] * 2,
        "series": ["Food", "Other"] * 2,
        "points": [1.2, -0.4, 1.0, 0.3],
    }
)
PAIRED = pl.DataFrame(
    {
        "month": [date(2024, 1, 1), date(2024, 2, 1)],
        "series": ["Since 2022"] * 2,
        "rate": [0.042, 0.044],
        "points": [2.5, 2.4],
    }
)


def test_a_rate_s_axis_writes_the_tenths_a_narrow_range_needs() -> None:
    # A rate is a share, whose axis takes its precision from its ticks, so
    # 3.5% and 4% are told apart, where .0% would write both as 4%
    lines = _layers(
        spec=monthly_lines(
            frame=PAIRED, series=["Since 2022"], measure=RATE, titled=TITLED
        ).to_dict()
    )[0]

    assert lines["encoding"]["y"]["axis"]["format"] == "~%"
    assert lines["encoding"]["tooltip"][-1]["format"] == ".1%"


def test_monthly_bars_stack_each_series_in_its_order_with_a_tooltip() -> None:
    spec = monthly_bars(
        frame=PARTS, series=["Food", "Other"], measure=POINTS, titled=TITLED
    ).to_dict()

    encoding = spec["encoding"]
    assert encoding["x"]["timeUnit"] == "yearmonth"
    assert encoding["y"]["axis"]["format"] == ",.6~g"
    assert encoding["color"]["scale"]["domain"] == ["Food", "Other"]
    assert encoding["order"]["field"] == "series_order"
    assert spec["transform"] == [
        {"calculate": 'indexof(["Food", "Other"], datum.series)', "as": "series_order"}
    ]
    assert spec["mark"]["cornerRadiusEnd"] == 0
    assert [(each["field"], each.get("format")) for each in encoding["tooltip"]] == [
        ("month", "%B %Y"),
        ("series", None),
        ("points", ",.2f"),
    ]


def test_paired_lines_join_each_series_months_in_time_order() -> None:
    spec = paired_lines(
        frame=PAIRED, series=["Since 2022"], x=RATE, y=POINTS, titled=TITLED
    ).to_dict()

    encoding = spec["encoding"]
    assert (encoding["x"]["field"], encoding["y"]["field"]) == ("rate", "points")
    assert encoding["x"]["scale"] == encoding["y"]["scale"] == {"zero": False}
    assert encoding["order"] == {"field": "month", "type": "temporal"}
    assert spec["mark"]["point"] == {"filled": True, "size": 24}
    assert [each["field"] for each in encoding["tooltip"]] == [
        "month",
        "series",
        "rate",
        "points",
    ]


YEARS = Measure(column="years", title="Years", unit=Unit.TENTHS)
# Panels of small multiples to a row
PANELS = 4
SCATTERED = pl.DataFrame(
    {
        "name": ["Q1", "Q2", "Q3"],
        "group": ["Others", "Others", "Picked"],
        "income": [1_000.0, 10_000.0, 50_000.0],
        "years": [55.5, 70.25, 80.0],
        "people": [1_000_000, 5_000_000, 200_000],
    }
)


def test_a_measure_in_tenths_is_written_to_a_tenth_and_never_in_thousandths() -> None:
    spec = yearly_lines(
        frame=YEARLY.rename({"price": "years"}),
        series=["London"],
        measure=YEARS,
        titled=TITLED,
    ).to_dict()

    assert spec["encoding"]["y"]["axis"]["format"] == ",.6~g"
    assert spec["encoding"]["tooltip"][-1]["format"] == ",.1f"


def test_a_fine_share_is_written_to_hundredths_of_a_point() -> None:
    # A policy rate of 5.25%, which a tenth would write 5.3%
    frame = pl.DataFrame(
        {"month": [date(2023, 8, 1)], "series": ["Fixtureland"], "rate": [0.0525]}
    )

    spec = monthly_lines(
        frame=frame,
        series=["Fixtureland"],
        measure=Measure(column="rate", title="Rate", unit=Unit.FINE_SHARE),
        titled=TITLED,
    ).to_dict()

    lines, _, hit = _layers(spec=spec)
    assert lines["encoding"]["tooltip"][-1]["format"] == ".2%"
    assert hit["encoding"]["tooltip"][-1]["format"] == ".2%"
    assert lines["encoding"]["y"]["axis"]["format"] == "~%"


def _scatter(*, groups: list[str], x_scale: AxisScale) -> dict[str, Any]:
    return scatter(
        frame=SCATTERED,
        x=Measure(column="income", title="Income", unit=Unit.COUNT),
        x_scale=x_scale,
        y=YEARS,
        size=Measure(column="people", title="People", unit=Unit.COUNT),
        groups=groups,
        titled=TITLED,
    ).to_dict()


def test_a_scatter_plot_spaces_x_as_asked_and_draws_the_last_group_on_top() -> None:
    spec = _scatter(groups=["Others", "Picked"], x_scale=AxisScale.LOG)

    encoding = spec["encoding"]
    assert encoding["x"]["scale"] == {"type": "log", "zero": False, "nice": False}
    assert encoding["color"]["scale"]["range"] == list(CATEGORICAL[:2])
    assert encoding["color"]["legend"] == {}
    assert encoding["order"] == {"field": "drawn", "type": "quantitative"}
    assert spec["transform"] == [
        {"calculate": 'indexof(["Others", "Picked"], datum.group)', "as": "drawn"}
    ]
    assert [each["field"] for each in encoding["tooltip"]] == [
        "name",
        "income",
        "years",
        "people",
    ]


def test_a_scatter_plot_of_one_group_needs_no_legend() -> None:
    spec = _scatter(groups=["Others"], x_scale=AxisScale.LINEAR)

    assert spec["encoding"]["x"]["scale"]["type"] == "linear"
    assert spec["encoding"]["color"]["legend"] is None


def test_a_scatter_plot_refuses_a_fourth_hue() -> None:
    with pytest.raises(ChartError) as raised:
        _scatter(groups=["A", "B", "C", "D"], x_scale=AxisScale.LINEAR)

    assert "a scatter plot has 3 hues" in str(raised.value)


def test_ranked_bars_run_from_the_largest_down_and_mark_a_reference() -> None:
    frame = pl.DataFrame({"name": ["Q1", "Q2"], "years": [30.0, 10.0]})

    spec = ranked_bars(
        frame=frame,
        measure=YEARS,
        reference=Reference(value=25, label="Target"),
        titled=TITLED,
    ).to_dict()

    bars, marked = _layers(spec=spec)
    assert bars["encoding"]["y"] == {
        "field": "name",
        "sort": "-x",
        "title": None,
        "type": "nominal",
    }
    assert bars["mark"]["color"] == CATEGORICAL[0]
    assert _values(spec=spec, layer=marked) == [{"value": 25, "label": "Target"}]
    assert spec["height"] == {"step": BAR_ROW}


def test_ranked_bars_without_a_reference_draw_the_bars_alone() -> None:
    frame = pl.DataFrame({"name": ["Q1"], "years": [30.0]})

    spec = ranked_bars(
        frame=frame, measure=YEARS, reference=None, titled=TITLED
    ).to_dict()

    assert len(_layers(spec=spec)) == 1


def test_small_multiples_draw_a_panel_a_series_on_one_axis() -> None:
    frame = pl.DataFrame(
        {
            "quarter": [date(2024, 1, 1)] * 2,
            "series": ["Q1", "Q2"],
            "years": [100.0, 90.0],
        }
    )

    spec = small_multiples(
        frame=frame, measure=YEARS, period=QUARTER, columns=PANELS, titled=TITLED
    ).to_dict()

    assert spec["facet"] == {"field": "series", "title": None, "type": "nominal"}
    assert spec["columns"] == PANELS
    assert spec["spec"]["encoding"]["y"]["field"] == "years"
    # Each quarter named as people write it
    assert spec["spec"]["encoding"]["tooltip"][0] == {
        "field": "quarter",
        "format": "Q%q %Y",
        "title": "Quarter",
        "type": "temporal",
    }
    assert spec["title"] == {"text": "A chart", "subtitle": "Of synthetic numbers"}


def test_period_bars_span_each_period_from_its_start_to_the_next() -> None:
    frame = pl.DataFrame(
        {
            "start": [date(2024, 1, 1), date(2024, 2, 1)],
            "end": [date(2024, 2, 1), date(2024, 3, 1)],
            "rows": [3, 4],
        }
    )

    spec = period_bars(
        frame=frame,
        period=Period(column="start", title="Month", format=MONTH_FORMAT),
        measure=ROWS,
        titled=TITLED,
    ).to_dict()

    encoding = spec["encoding"]
    assert (encoding["x"]["field"], encoding["x2"]["field"]) == ("start", "end")
    assert [(each["field"], each.get("format")) for each in encoding["tooltip"]] == [
        ("start", MONTH_FORMAT),
        ("rows", ",.0f"),
    ]


def test_a_brushable_chart_brushes_across_by_one_name() -> None:
    chart = band_bars(
        frame=BANDS, banded=PRICE_BANDS, measure=SHARE, counted=SALES, titled=TITLED
    )

    spec = brushable(chart=chart).to_dict()

    assert spec["params"] == [
        {"name": BRUSH, "select": {"type": "interval", "encodings": ["x"]}}
    ]


def test_a_cell_map_shades_each_cell_by_the_quantiles_of_all() -> None:
    frame = pl.DataFrame(
        {"latitude": [51.55, 51.65], "longitude": [-0.15, -0.05], "rows": [2, 900]}
    )

    spec = cell_map(frame=frame, measure=ROWS, titled=TITLED).to_dict()

    encoding = spec["encoding"]
    assert (encoding["latitude"]["field"], encoding["longitude"]["field"]) == (
        "latitude",
        "longitude",
    )
    assert spec["projection"] == {"type": "mercator"}
    assert encoding["color"]["scale"] == {
        "type": "quantile",
        "range": list(SEQUENTIAL_MARKED),
    }
    assert [each["field"] for each in encoding["tooltip"]] == [
        "latitude",
        "longitude",
        "rows",
    ]
