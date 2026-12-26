from typing import TYPE_CHECKING

from fryer.core.data_id import inputs_hash
from fryer.core.ids import ContentHash, DataId, RunId
from fryer.store.exported import NOTHING, exported
from fryer.store.ledger_export import InputRow, SnapshotEntryRow
from fryer.ui.data_graph import AssetNode, DataGraph, Edge, data_graph
from tests.store.sample_export import (
    FIRST,
    RAW,
    RAW_2024,
    RAW_2025,
    SALES,
    SALES_2024,
    SALES_2025,
    SECOND,
    synthetic_hash,
)
from tests.ui.space import sample_space

if TYPE_CHECKING:
    from pathlib import Path

RAW_HASH = inputs_hash(inputs={RAW: {"2024": RAW_2024, "2025": RAW_2025}})
SALES_HASH = inputs_hash(inputs={SALES: {"2024": SALES_2024, "2025": SALES_2025}})
GRAPH = DataGraph(
    run=SECOND,
    nodes=(
        AssetNode(asset=SALES, content_hash=SALES_HASH, keys=2),
        AssetNode(asset=RAW, content_hash=RAW_HASH, keys=2),
    ),
    edges=(Edge(source=RAW, target=SALES),),
)


def test_the_graph_shows_every_published_asset_by_name_and_hash(
    tmp_path: Path,
) -> None:
    graph = data_graph(exported=exported(root=sample_space(folder=tmp_path)))

    assert graph == GRAPH


def test_an_asset_hash_is_that_of_the_snapshot_readers_see(tmp_path: Path) -> None:
    # The first run published sales 2024 alone, so its sales hash was another
    known = exported(root=sample_space(folder=tmp_path))
    first = tuple(each for each in known.snapshot_entries if each.run == FIRST)

    graph = data_graph(exported=known.model_copy(update={"snapshot_entries": first}))

    assert graph.run == FIRST
    assert graph.nodes[0] == AssetNode(
        asset=SALES,
        content_hash=inputs_hash(inputs={SALES: {"2024": SALES_2024}}),
        keys=1,
    )
    assert graph.nodes[0].content_hash != SALES_HASH


def test_edges_come_from_the_inputs_of_published_content_alone(
    tmp_path: Path,
) -> None:
    known = exported(root=sample_space(folder=tmp_path))
    third = RunId("sample-run-3")
    # Sales 2025 built twice to the same content, the second time from new
    # postcodes, and once more to content readers do not see, from crime
    aliased = DataId(synthetic_hash(label="aliased"))
    unseen = DataId(synthetic_hash(label="unseen"))
    postcodes, crime = "raw.ons.postcode_directory", "raw.police.street_crime"
    rebuilt = known.versions[1].model_copy(update={"run": third, "data_id": aliased})
    held = known.versions[1].model_copy(
        update={
            "run": third,
            "data_id": unseen,
            "content_hash": ContentHash(synthetic_hash(label="unseen sales")),
        }
    )
    more = known.model_copy(
        update={
            "versions": (*known.versions, rebuilt, held),
            "inputs": (
                *known.inputs,
                _input(data_id=aliased, asset=postcodes),
                _input(data_id=unseen, asset=crime),
            ),
            "snapshot_entries": (
                *known.snapshot_entries,
                *_published(asset=postcodes),
            ),
        }
    )

    graph = data_graph(exported=more)

    assert graph.edges == (
        Edge(source=RAW, target=SALES),
        Edge(source=postcodes, target=SALES),
    )


def test_a_space_no_run_has_published_in_has_an_empty_graph() -> None:
    assert data_graph(exported=NOTHING) == DataGraph(run=None, nodes=(), edges=())


def _input(*, data_id: DataId, asset: str) -> InputRow:
    return InputRow(
        data_id=data_id,
        input_asset=asset,
        input_key="2026-11",
        input_content_hash=ContentHash(synthetic_hash(label=asset)),
    )


def _published(*, asset: str) -> tuple[SnapshotEntryRow, ...]:
    return (
        SnapshotEntryRow(
            run=SECOND,
            asset=asset,
            key="2026-11",
            content_hash=ContentHash(synthetic_hash(label=asset)),
        ),
    )
