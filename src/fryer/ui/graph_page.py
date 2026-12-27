from typing import TYPE_CHECKING

import marimo as mo

from fryer.store.exported import exported
from fryer.ui.data_graph import data_graph

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.ui.data_graph import AssetNode, DataGraph

# Enough to tell hashes apart by eye; the full hash is in the table below
SHORT = 12


def graph_page(*, root: Path) -> mo.Html:
    # root is an access class's tree, read through its ledger export alone,
    # as fryer status reads it
    graph = data_graph(exported=exported(root=root))
    if graph.run is None:
        return mo.md("# Data graph\n\nNo run has published a snapshot yet.")
    return mo.vstack(
        [
            mo.md(f"# Data graph\n\nAs published by run `{graph.run}`."),
            mo.mermaid(mermaid(graph=graph)),
            mo.md(_table(graph=graph)),
        ]
    )


def label(*, node: AssetNode) -> str:
    return f"{node.asset} · {node.content_hash[:SHORT]}"


def mermaid(*, graph: DataGraph) -> str:
    # Nodes are numbered, as an asset's name is no Mermaid id, and quoted, as
    # its dots are no Mermaid label
    ids = {node.asset: f"n{index}" for index, node in enumerate(graph.nodes)}
    lines = ["flowchart LR"]
    lines += [f'    {ids[node.asset]}["{label(node=node)}"]' for node in graph.nodes]
    lines += [f"    {ids[edge.source]} --> {ids[edge.target]}" for edge in graph.edges]
    return "\n".join(lines)


def _table(*, graph: DataGraph) -> str:
    rows = [
        f"| `{node.asset}` | {node.keys} | `{node.content_hash}` |"
        for node in graph.nodes
    ]
    return "\n".join(["| Asset | Keys | Content hash |", "|---|---|---|", *rows])
