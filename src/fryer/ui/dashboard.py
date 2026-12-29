import html
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Protocol

import marimo as mo

from fryer.cli.tables import timestamp
from fryer.core.load import load_declaration
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui.areas import OUTLINES, REGIONS, Area, areas_of
from fryer.ui.charts import Unit
from fryer.ui.html import code, html_table, shown
from fryer.ui.published import Compared, compared
from fryer.ui.snapshot import (
    Published,
    Snapshot,
    newest_snapshot,
    published,
    read_of,
)
from fryer.ui.written import (
    figure_text,
    fine_percent,
    hundredths,
    percent,
    pounds,
    tenths,
    whole,
)
from fryer.validate.drift import allowed_change

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import AssetName, Declaration, Key
    from fryer.run.output import AssetFreshness

# What every subject dashboard shows of where its figures come from, so each
# says its version as the plan asks of every page: the snapshot, when what it
# reads last changed, what that was built from, and its licence and
# attribution; and the figures it is checked against

# How a table writes a figure it has no value for
NO_VALUE = "—"


@dataclass(frozen=True, kw_only=True)
class DashboardReads:
    # What a subject dashboard reads of the newest snapshot, once a session:
    # its aggregates as readers see them, by name, never the rows they count;
    # the declarations it gives the licences of; when each asset last
    # changed; and the figures the aggregates are checked against. England's
    # regions outlined, read as the aggregates are, for a page that maps
    # them; None for a page that does not, or where the snapshot holds no
    # outlines, and the map is left out
    snapshot: Snapshot
    aggregates: Mapping[AssetName, Published]
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    outlines: Published | None
    areas: tuple[Area, ...] | None


def dashboard_reads(
    *, root: Path, datasets: Path, aggregates: Sequence[AssetName], mapped: bool
) -> DashboardReads | None:
    # root is an access class's tree, read through its ledger export and its
    # objects; None until every aggregate is published. Only a page that is
    # mapped reads the outlines, and gives their licence
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    held = {
        asset: published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in aggregates
    }
    shown_aggregates = {asset: each for asset, each in held.items() if each is not None}
    if len(shown_aggregates) < len(held):
        return None
    outlines = (
        published(root=root, exported=found, snapshot=snapshot, asset=REGIONS)
        if mapped
        else None
    )
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml") for asset in aggregates
    }
    licensed = (
        declarations
        if outlines is None
        else declarations
        | {REGIONS: load_declaration(path=datasets / f"{REGIONS}.toml")}
    )
    return DashboardReads(
        snapshot=snapshot,
        aggregates=shown_aggregates,
        declarations=tuple(licensed.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        outlines=outlines,
        areas=None
        if outlines is None
        else areas_of(root=root, boundaries=outlines, key=OUTLINES),
    )


def not_published(*, asset: str, year: int) -> str:
    # Said where the page would draw an aggregate's year, so a key a check
    # holds, or one not built yet, is not read as a year with none in it
    return (
        f"Key {year} of {code(text=asset)} is not published here, as a check may"
        " hold it, so nothing of it is shown."
    )


class Params(Protocol):
    # The page's address's query, as mo.query_params gives it, so a view can
    # be bookmarked or sent

    def get(self, key: str, /) -> str | list[str] | None: ...

    def set(self, key: str, value: str, /) -> None: ...


def picker(
    *, label: str, options: Mapping[str, str], params: Params, name: str
) -> mo.ui.dropdown:
    # Options by the text shown, each giving the value kept in the address;
    # the address's value is picked first, or else the first option
    asked = params.get(name)
    chosen = [shown for shown, value in options.items() if value == asked]
    return mo.ui.dropdown(
        options=dict(options),
        value=(chosen or list(options))[0],
        label=label,
        on_change=partial(params.set, name),
    )


def version_text(
    *,
    snapshot: Snapshot,
    freshness: Sequence[AssetFreshness],
    published: Sequence[Published],
) -> str:
    fresh = {each.asset: each for each in freshness}
    lines = [
        (
            f"From the snapshot of run {code(text=snapshot.run.run)}, which"
            f" started {timestamp(at=snapshot.run.started_at)}."
        )
    ]
    for each in published:
        changed = fresh[each.asset]
        built = " and ".join(
            f"{code(text=asset)} {shown(text=keys_text(keys=keys))}"
            for asset, keys in read_of(published=each).items()
        )
        lines.append(
            f"{code(text=each.asset)}: {shown(text=keys_text(keys=tuple(each.keys)))},"
            f" last changed {timestamp(at=changed.changed_at)}, built from {built}."
        )
    return " ".join(lines)


def keys_text(*, keys: Sequence[Key]) -> str:
    # Keys sort in time order, so a run of them is said by its ends
    ordered = sorted(keys)
    if len(ordered) == 1:
        return f"key {ordered[0]}"
    return f"{len(ordered)} keys, {ordered[0]} to {ordered[-1]}"


def licence_text(*, declarations: Sequence[Declaration]) -> str:
    # Each licence and attribution said once, however many assets share it
    said = dict.fromkeys(
        (declaration.licence, declaration.attribution) for declaration in declarations
    )
    return "\n\n".join(
        f"Licence: {shown(text=licence)}. {shown(text=attribution)}"
        for licence, attribution in said
    )


def compared_table(*, compared: Sequence[Compared]) -> str:
    rows = [
        (
            each.figure.label,
            f"{each.figure.key} of {each.asset}",
            _figure(value=each.figure.published, unit=each.unit),
            NO_VALUE
            if each.measured is None
            else _figure(value=each.measured, unit=each.unit),
            _allowed(compared=each),
            each.outcome,
        )
        for each in compared
    ]
    return html_table(
        header=("Figure", "Key", "Published", "From the data", "Allowed", "Result"),
        rows=rows,
    )


def _allowed(*, compared: Compared) -> str:
    # The values the check allows, worked out as the check works them out
    # and written in the figure's own unit, so its tolerance is worded once,
    # in the check's rule
    figure, unit = compared.figure, compared.unit
    centre = figure.published
    allowed = allowed_change(
        centre=centre, change=figure.change, max_change=figure.max_change
    )
    return (
        f"{_figure(value=centre - allowed, unit=unit)} to"
        f" {_figure(value=centre + allowed, unit=unit)}"
    )


def _figure(*, value: float, unit: Unit | None) -> str:
    # As its unit writes it, but a share finer, beside the range it must be in
    if unit is None:
        return figure_text(value=value)
    if unit is Unit.SHARE:
        return fine_percent(value=value)
    return _written(value=value, unit=unit)


def quotes_text(*, compared: Sequence[Compared]) -> str:
    # Each source once, with its own words, as the declarations quote it
    said = dict.fromkeys((each.figure.source, each.figure.quote) for each in compared)
    return "\n\n".join(
        f'<blockquote>{shown(text=quote)}<br><a href="{html.escape(source)}">'
        f"{shown(text=source)}</a></blockquote>"
        for source, quote in said
    )


def table_view(
    *, frame: pl.DataFrame, title: str, units: Mapping[str, Unit]
) -> mo.Html:
    # The numbers a chart draws, folded away, for a reader its colours fail:
    # each column of a measure written as its unit says, the rest as they are,
    # and a measure with no value as a dash
    rows = [
        tuple(
            str(value)
            if column not in units
            else NO_VALUE
            if value is None
            else _written(value=value, unit=units[column])
            for column, value in zip(frame.columns, row, strict=True)
        )
        for row in frame.iter_rows()
    ]
    return mo.accordion({title: mo.Html(html_table(header=frame.columns, rows=rows))})


def _written(*, value: float, unit: Unit) -> str:
    if unit is Unit.POUNDS:
        return pounds(value=value)
    if unit is Unit.SHARE:
        return percent(value=value)
    if unit is Unit.FINE_SHARE:
        return fine_percent(value=value)
    if unit is Unit.TENTHS:
        return tenths(value=value)
    if unit is Unit.POINTS:
        return hundredths(value=value)
    # Rounded, as a chart's tooltip writes it, as a count can be an estimate
    # of fractions, as DfT's adjusted severity is
    return whole(value=round(value))


def checked_section(*, compared: Sequence[Compared]) -> str:
    return "\n\n".join(
        [
            "## Checked against published work",
            (
                "Each figure here was published by an official source, and is"
                " worked out again from the key it is of as each run judges the"
                " key: one outside what is allowed holds the key back, so"
                " readers keep the version before it."
            ),
            compared_table(compared=compared),
            quotes_text(compared=compared),
        ]
    )
