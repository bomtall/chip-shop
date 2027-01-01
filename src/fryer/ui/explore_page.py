from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

import marimo as mo

from fryer.core.declaration import DType
from fryer.ui.charts import BRUSH
from fryer.ui.conditions import (
    ConditionError,
    Operator,
    conditions_of,
    filtered,
    param_of,
)
from fryer.ui.dashboard import keys_text, licence_text, picker, version_text
from fryer.ui.explore import (
    ChartKind,
    brushed,
    charted_of,
    drawn_of,
    explored_of,
)
from fryer.ui.html import code, shown
from fryer.ui.relation import PLACE, QueryRefusedError, columns_of, counted, quoted
from fryer.ui.rows import (
    PAGE,
    PAGE_ROWS,
    order_of,
    page_picker,
    pages_in,
    rows_page,
    rows_table,
    sort_picker,
)
from fryer.ui.written import count_of, whole

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    import duckdb

    from fryer.core.declaration import AssetName
    from fryer.ui.conditions import Condition
    from fryer.ui.explore import Charted, Explorable, Explored, Filter

# The Explore page: any asset readers see, picked, filtered, charted, mapped
# where its rows name a postcode, and paged through, each view kept in the
# page's address so it can be bookmarked or sent

TITLE = "# Explore"
# The parameters the address keeps the asset and its chart in, beside each
# filter's, the sort's and the page's; marimo keeps the page's own file in
# the address too
ASSET, CHART, FILE = "asset", "chart", "file"
# How each filter's control is labelled, after its column
_SAID: Mapping[Operator, str] = {
    Operator.IN: "is one of",
    Operator.EQUALS: "is",
    Operator.CONTAINS: "contains",
    Operator.FROM: "from",
    Operator.UP_TO: "up to",
}
# What a truth's picker shows for either value
EITHER = "Either"
_CHARTED: Mapping[ChartKind, str] = {
    ChartKind.BANDS: "in bands",
    ChartKind.OVER_TIME: "over time",
    ChartKind.COMMONEST: "its commonest values",
}


class Params(Protocol):
    # The page's address's query, as mo.query_params gives it

    def __iter__(self) -> Iterator[str]: ...

    def get(self, key: str, /) -> str | list[str] | None: ...

    def get_all(self, key: str, /) -> list[str]: ...

    def set(self, key: str, value: str | list[str], /) -> None: ...

    def remove(self, key: str, /) -> None: ...


@dataclass(frozen=True, kw_only=True)
class Asked:
    # The filters' values, as the address writes them, read as it is read
    values: Mapping[str, tuple[str, ...]]

    def __iter__(self) -> Iterator[str]:
        return iter(self.values)

    def get_all(self, key: str, /) -> list[str]:
        return list(self.values[key])


@dataclass(frozen=True, kw_only=True)
class Opened:
    # An asset as the page opened it: how many rows it has, and what the
    # address asked of them, each filter a control shows by its values, as
    # asked, and every other condition, applied as asked and said so; or why
    # those others were refused. A control's value is read again from the
    # control, so one the column cannot hold is refused only until changed
    explored: Explored
    rows: int
    controlled: Mapping[str, tuple[str, ...]]
    fixed: tuple[Condition, ...]
    refused: str | None


@dataclass(frozen=True, kw_only=True)
class Narrowed:
    # The rows the filters keep, or why they are refused, and the chart of
    # them, or why it is, as a chart can ask more than the rows do
    relation: duckdb.DuckDBPyRelation | None
    refused: str | None
    charted: Charted | None
    chart_refused: str | None


@dataclass(frozen=True, kw_only=True)
class Brushed:
    # The rows a brush across the chart keeps of them, and how many
    relation: duckdb.DuckDBPyRelation | None
    rows: int
    refused: str | None


def asset_picker(
    *, explorable: Explorable | None, params: Params
) -> mo.ui.dropdown | None:
    # None where nothing can be shown
    if explorable is None or not explorable.shown:
        return None
    assets = list(explorable.shown)
    asked = params.get(ASSET)
    return mo.ui.dropdown(
        options=assets,
        value=asked if isinstance(asked, str) and asked in assets else assets[0],
        label="Asset",
        on_change=lambda asset: picked(params=params, asset=asset),
    )


def picked(*, params: Params, asset: AssetName) -> None:
    # Another asset is explored afresh, as its columns are not the last one's
    for key in list(params):
        if key != FILE:
            params.remove(key)
    params.set(ASSET, asset)


def opened_of(
    *, explorable: Explorable | None, asset: mo.ui.dropdown | None, params: Params
) -> Opened | None:
    if explorable is None or asset is None:
        return None
    explored = explored_of(explorable=explorable, asset=asset.value)
    rows = counted(relation=explored.relation)
    controls = {each.name: each for each in explored.filters}
    asked = {name: tuple(params.get_all(name)) for name in params}
    controlled = {
        name: texts
        for name, texts in asked.items()
        if name in controls and _holds(each=controls[name], texts=texts)
    }
    try:
        fixed = conditions_of(
            params=Asked(
                values={
                    name: texts
                    for name, texts in asked.items()
                    if name not in controlled
                }
            ),
            columns=explored.columns,
        )
    except ConditionError as error:
        return Opened(
            explored=explored,
            rows=rows,
            controlled=controlled,
            fixed=(),
            refused=str(error),
        )
    return Opened(
        explored=explored, rows=rows, controlled=controlled, fixed=fixed, refused=None
    )


def _holds(*, each: Filter, texts: Sequence[str]) -> bool:
    # A control shows one value, or for IN any number; more than one given
    # a control of one is left to be refused, not shown as the first alone
    return each.operator == Operator.IN or len(texts) == 1


def filter_controls(
    *, opened: Opened | None, params: Params
) -> mo.ui.dictionary | None:
    # Each starts at what the address asked, and a change is written back,
    # the rows then shown from their first page
    if opened is None:
        return None
    return mo.ui.dictionary(
        {
            each.name: _control(each=each, texts=opened.controlled.get(each.name, ()))
            for each in opened.explored.filters
        },
        on_change=lambda values: set_filters(params=params, values=values),
    )


def _control(
    *, each: Filter, texts: Sequence[str]
) -> mo.ui.text | mo.ui.multiselect | mo.ui.dropdown:
    label = f"{each.column} {_SAID[each.operator]}"
    if each.choices is None:
        return mo.ui.text(value=next(iter(texts), ""), label=label)
    if each.operator == Operator.IN:
        # A value the address asked that the declaration does not name is
        # offered too, so it is shown as asked
        return mo.ui.multiselect(
            options=list(dict.fromkeys((*each.choices, *texts))),
            value=list(texts),
            label=label,
        )
    # Likewise a value the address asked, so it is shown, and refused, as asked
    options = {
        _shown_as(text=choice): choice
        for choice in dict.fromkeys((*each.choices, *texts))
    }
    return mo.ui.dropdown(
        options={EITHER: "", **options},
        value=next((_shown_as(text=text) for text in texts), EITHER),
        label=label,
    )


def _shown_as(*, text: str) -> str:
    # An asked value named like the empty choice would replace it, leaving no
    # way to clear the filter from the page
    return f'"{text}"' if text == EITHER else text


def set_filters(*, params: Params, values: Mapping[str, object]) -> None:
    for name, value in values.items():
        texts = texts_of(value=value)
        if texts:
            params.set(name, list(texts))
        else:
            params.remove(name)
    params.remove(PAGE)


def texts_of(*, value: object) -> tuple[str, ...]:
    # A box's text without the spaces around it, none where it is empty, or
    # each value picked
    if isinstance(value, str):
        text = value.strip()
        return (text,) if text else ()
    if isinstance(value, list):
        return tuple(str(each) for each in value)
    return ()


def chart_picker(*, opened: Opened | None, params: Params) -> mo.ui.dropdown | None:
    # None where no column is charted
    if opened is None or not opened.explored.chartables:
        return None
    options = {
        f"{each.column}, {_CHARTED[each.kind]}": each.column
        for each in opened.explored.chartables
    }
    return picker(label="Chart", options=options, params=params, name=CHART)


def listed(*, opened: Opened) -> tuple[str, ...]:
    # Every column its objects hold but a shape, which has no order a person
    # reads and whose bytes no table shows
    return tuple(
        name
        for name in columns_of(relation=opened.explored.relation)
        if name not in shapes_of(opened=opened)
    )


def shapes_of(*, opened: Opened) -> tuple[str, ...]:
    return tuple(
        name
        for name, column in opened.explored.columns.items()
        if column.dtype == DType.GEOMETRY
    )


def sort_of(*, opened: Opened | None, params: Params) -> mo.ui.dropdown | None:
    if opened is None:
        return None
    return sort_picker(params=params, columns=listed(opened=opened))


def narrowed_of(
    *,
    opened: Opened | None,
    filters: mo.ui.dictionary | None,
    chart: mo.ui.dropdown | None,
) -> Narrowed | None:
    if opened is None or filters is None:
        return None
    if opened.refused is not None:
        return _refused(refused=opened.refused)
    explored = opened.explored
    chosen = [
        each
        for each in explored.chartables
        if chart is not None and each.column == chart.value
    ]
    subtitle = (
        f"Of {keys_text(keys=tuple(explored.published.keys))}, the rows the"
        " filters keep"
    )
    try:
        conditions = (
            *opened.fixed,
            *conditions_of(
                params=Asked(
                    values={
                        name: texts
                        for name, value in filters.value.items()
                        if (texts := texts_of(value=value))
                    }
                ),
                columns=explored.columns,
            ),
        )
    except ConditionError as error:
        return _refused(refused=str(error))
    relation = filtered(relation=explored.relation, conditions=conditions)
    try:
        charted = (
            charted_of(relation=relation, chartable=chosen[0], subtitle=subtitle)
            if chosen
            else None
        )
    except QueryRefusedError as error:
        return Narrowed(
            relation=relation, refused=None, charted=None, chart_refused=str(error)
        )
    return Narrowed(
        relation=relation, refused=None, charted=charted, chart_refused=None
    )


def _refused(*, refused: str) -> Narrowed:
    return Narrowed(relation=None, refused=refused, charted=None, chart_refused=None)


def chart_of(*, narrowed: Narrowed | None) -> mo.ui.altair_chart | None:
    # Its own element, so a brush across it runs again what reads it
    if narrowed is None or narrowed.charted is None or narrowed.charted.chart is None:
        return None
    return mo.ui.altair_chart(narrowed.charted.chart)


def brushed_of(
    *, narrowed: Narrowed | None, drawn: mo.ui.altair_chart | None
) -> Brushed | None:
    return kept_of(
        narrowed=narrowed,
        selected={} if drawn is None else drawn.selections.get(BRUSH, {}),
    )


def kept_of(
    *, narrowed: Narrowed | None, selected: Mapping[str, object]
) -> Brushed | None:
    # The rows a brush's span, as Vega gives it, keeps of those narrowed
    if narrowed is None:
        return None
    if narrowed.relation is None:
        return Brushed(relation=None, rows=0, refused=narrowed.refused)
    conditions = (
        ()
        if narrowed.charted is None
        else brushed(charted=narrowed.charted, selected=selected)
    )
    relation = filtered(relation=narrowed.relation, conditions=conditions)
    try:
        rows = counted(relation=relation)
    except QueryRefusedError as error:
        return Brushed(relation=None, rows=0, refused=str(error))
    return Brushed(relation=relation, rows=rows, refused=None)


def rows_picker(*, brushed: Brushed | None, params: Params) -> mo.ui.number | None:
    if brushed is None or brushed.relation is None:
        return None
    return page_picker(params=params, pages=pages_in(rows=brushed.rows, size=PAGE_ROWS))


def map_of(*, opened: Opened | None, brushed: Brushed | None) -> mo.Html | None:
    # None where the rows are not mapped; worked out apart from the rows'
    # page, so turning one maps nothing again
    if opened is None or brushed is None or brushed.relation is None:
        return None
    mapped = opened.explored.mapped
    if mapped is None:
        return None
    try:
        drawn = drawn_of(relation=brushed.relation, mapped=mapped)
    except QueryRefusedError as error:
        return mo.md(f"## Where\n\n{shown(text=str(error))}")
    cells = drawn.gridded
    placed = (
        f"{whole(value=cells.placed)} of the {count_of(value=cells.rows, noun='row')}"
        f" are placed by their {code(text=mapped.on)}; the rest, of no"
        f" {code(text=mapped.on)} or one {code(text=mapped.lookup.asset)} does"
        " not place, are not on the map."
    )
    return mo.vstack(
        [
            mo.md(f"## Where\n\n{placed}"),
            *([] if drawn.chart is None else [drawn.chart]),
        ]
    )


def explore_page(  # noqa: PLR0913 - every element the page shows, each its own cell's
    *,
    explorable: Explorable | None,
    asset: mo.ui.dropdown | None,
    opened: Opened | None,
    filters: mo.ui.dictionary | None,
    chart: mo.ui.dropdown | None,
    narrowed: Narrowed | None,
    drawn: mo.ui.altair_chart | None,
    brushed: Brushed | None,
    mapped: mo.Html | None,
    sort: mo.ui.dropdown | None,
    page: mo.ui.number | None,
) -> mo.Html:
    if explorable is None:
        return mo.md(
            f"{TITLE}\n\nNo snapshot is published yet, so nothing can be explored."
        )
    if (
        opened is None
        or asset is None
        or filters is None
        or narrowed is None
        or brushed is None
    ):
        return mo.md(
            f"{TITLE}\n\nNo table readers see is declared here with terms that"
            " let the console show it."
        )
    explored = opened.explored
    declaration = explored.declaration
    lookup = [] if explored.mapped is None else [explored.mapped.lookup.asset]
    licensed = [declaration] + [
        explorable.shown[each].declaration
        for each in lookup
        if each != declaration.name
    ]
    return mo.vstack(
        [
            mo.md(TITLE),
            asset,
            mo.md(
                f"{shown(text=declaration.description)}\n\n"
                + version_text(
                    snapshot=explorable.snapshot,
                    freshness=explorable.freshness,
                    published=(explored.published,),
                )
            ),
            mo.md("## Filters"),
            # Each control laid out by itself, which the dictionary keeps in
            # step, as the dictionary's own look names every one twice
            mo.hstack(
                [filters[each.name] for each in explored.filters],
                justify="start",
                wrap=True,
            ),
            *_fixed(fixed=opened.fixed),
            mo.md("## Chart"),
            *_charted(chart=chart, narrowed=narrowed, drawn=drawn),
            *_rows(opened=opened, brushed=brushed, mapped=mapped, sort=sort, page=page),
            mo.md(
                "## Licence and attribution\n\n" + licence_text(declarations=licensed)
            ),
        ]
    )


def _fixed(*, fixed: Sequence[Condition]) -> list[mo.Html]:
    # Said, as no control shows them
    if not fixed:
        return []
    asked = ", ".join(
        code(text=f"{name}={','.join(texts)}")
        for name, texts in (param_of(condition=each) for each in fixed)
    )
    return [mo.md(f"The address also asks {asked}, which no filter here shows.")]


def _charted(
    *,
    chart: mo.ui.dropdown | None,
    narrowed: Narrowed,
    drawn: mo.ui.altair_chart | None,
) -> list[object]:
    # Where the rows are refused, the rows' section says why
    if chart is None:
        return [mo.md("No column of the asset is charted.")]
    if narrowed.refused is not None:
        return [chart]
    if narrowed.chart_refused is not None:
        return [chart, mo.md(shown(text=narrowed.chart_refused))]
    if drawn is None:
        return [chart, mo.md("The rows the filters keep hold no value to chart.")]
    return [chart, drawn]


def _rows(
    *,
    opened: Opened,
    brushed: Brushed,
    mapped: mo.Html | None,
    sort: mo.ui.dropdown | None,
    page: mo.ui.number | None,
) -> list[object]:
    relation = brushed.relation
    if relation is None or sort is None or page is None:
        return [mo.md(f"## Rows\n\n{shown(text=brushed.refused or '')}")]
    columns = listed(opened=opened)
    try:
        shown_page = rows_page(
            relation=relation.select(
                ", ".join(quoted(column=each) for each in (*columns, *PLACE))
            ),
            order=order_of(sort=sort.value, columns=columns),
            number=1 if page.value is None else int(page.value),
            size=PAGE_ROWS,
        )
    except QueryRefusedError as error:
        return [mo.md(f"## Rows\n\n{shown(text=str(error))}")]
    shapes = shapes_of(opened=opened)
    unshown = (
        f" Its shapes, in {', '.join(code(text=each) for each in shapes)}, are"
        " not shown."
        if shapes
        else ""
    )
    kept = (
        f"{whole(value=brushed.rows)} of the"
        f" {count_of(value=opened.rows, noun='row')} are kept.{unshown}"
    )
    return [
        *([] if mapped is None else [mapped]),
        mo.md(f"## Rows\n\n{kept}"),
        mo.hstack([sort, page], justify="start"),
        mo.Html(rows_table(page=shown_page)),
    ]
