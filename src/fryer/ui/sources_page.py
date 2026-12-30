from typing import TYPE_CHECKING

import marimo as mo

from fryer.cli.tables import SHORT_HASH, timestamp
from fryer.store.exported import exported
from fryer.ui.html import code, html_table, shown
from fryer.ui.sources import sources

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.ledger_export import FetchRow, ProbeRow, StepRow
    from fryer.ui.sources import Failing, Source, SourceKey

# Shown where the source sent no such marker, or the ledger holds no such row
NONE = "—"


def sources_page(*, root: Path) -> mo.Html:
    # root is an access class's tree, read through its ledger export alone,
    # as the data graph page reads it
    found = sources(exported=exported(root=root))
    if not found:
        return mo.md("# Sources\n\nNo source has been fetched from yet.")
    return mo.md("\n\n".join(["# Sources", *(section(source=each) for each in found)]))


def section(*, source: Source) -> str:
    hosts = ", ".join(code(text=host) for host in source.hosts) or NONE
    return "\n\n".join(
        [
            f"## {code(text=source.asset)}",
            f"From {hosts}. Last probe: {shown(text=probe_line(probe=source.probe))}.",
            _table(keys=source.keys),
        ]
    )


def probe_line(*, probe: StepRow | None) -> str:
    if probe is None:
        return "never"
    line = f"{timestamp(at=probe.started_at)}, run {probe.run}, {probe.outcome}"
    return line if probe.error is None else f"{line}: {probe.error}"


def probe_saw(*, probe: ProbeRow | None) -> str:
    # Beside the newest fetch's markers, so a key found changed shows which
    # differ, and the reason says what the run did about it
    if probe is None:
        return NONE
    line = f"{timestamp(at=probe.probed_at)}, run {probe.run}, {probe.outcome}"
    if probe.url is not None:
        etag = NONE if probe.etag is None else probe.etag
        modified = (
            NONE if probe.last_modified is None else timestamp(at=probe.last_modified)
        )
        size = NONE if probe.size is None else f"{probe.size:,}"
        line = f"{line}: ETag {etag}, Last-Modified {modified}, bytes {size}"
    return line if probe.reason is None else f"{line}; {probe.reason}"


def failure(*, failing: Failing | None) -> str:
    if failing is None:
        return NONE
    last = failing.streak.last
    said = "" if last.error is None else f": {last.error}"
    return (
        f"{failing.streak.attempts} in a row, the last {last.outcome} at "
        f"{last.action} in run {last.run}{said}; tried again from "
        f"{timestamp(at=failing.retry_at)}"
    )


def row(*, key: SourceKey) -> tuple[str, ...]:
    return (
        key.key,
        *_fetched(fetch=key.newest),
        probe_saw(probe=key.probed),
        NONE
        if key.changed is None
        else f"{timestamp(at=key.changed.fetched_at)}, run {key.changed.run}",
        NONE if key.seen is None else key.seen[:SHORT_HASH],
        failure(failing=key.failing),
    )


def _fetched(*, fetch: FetchRow | None) -> list[str]:
    # What the next probe compares against: the markers of the newest fetch
    if fetch is None:
        return [NONE] * 5
    return [
        f"{timestamp(at=fetch.fetched_at)}, run {fetch.run}",
        NONE if fetch.etag is None else fetch.etag,
        NONE if fetch.last_modified is None else timestamp(at=fetch.last_modified),
        f"{fetch.bytes:,}",
        fetch.content_hash[:SHORT_HASH],
    ]


def _table(*, keys: tuple[SourceKey, ...]) -> str:
    return html_table(
        header=(
            "Key",
            "Last fetched",
            "ETag",
            "Last-Modified",
            "Bytes",
            "Content",
            "Last probe saw",
            "Content last changed",
            "Readers see",
            "Failures",
        ),
        rows=[row(key=each) for each in keys],
    )
