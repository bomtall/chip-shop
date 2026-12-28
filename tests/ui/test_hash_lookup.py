from typing import TYPE_CHECKING

import pytest

from fryer.core.ids import RunId
from fryer.store.exported import NOTHING, exported
from fryer.ui.hash_lookup import HashKind, LookupOutcome, lookup
from tests.store.sample_export import (
    CODE,
    CONFIG,
    DATA_2024,
    ENVIRONMENT,
    FETCH_CODE,
    FIRST,
    GIT_SHA,
    IMAGE,
    RAW,
    RAW_2024,
    SALES,
    SALES_2024,
    SECOND,
    synthetic_hash,
)
from tests.ui.space import sample_space
from tests.ui.test_data_graph import RAW_HASH, SALES_HASH

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.exported import Exported

SALES_2024_RECORDED = f"{SALES} 2024, as run {FIRST} recorded it"


def _known(*, tmp_path: Path) -> Exported:
    return exported(root=sample_space(folder=tmp_path))


@pytest.mark.parametrize(
    ("value", "kind", "where"),
    [
        (
            SALES_2024,
            HashKind.CONTENT_HASH,
            (
                f"what readers see of {SALES} 2024, published by 2 runs,"
                f" from {FIRST} to {SECOND}"
            ),
        ),
        (
            RAW_2024,
            HashKind.RAW_HASH,
            (
                f"the bytes of {RAW} 2024, fetched in run {FIRST}"
                " from https://files.example.com/pp-2024.csv"
            ),
        ),
        (
            DATA_2024,
            HashKind.DATA_ID,
            f"the data id of {SALES_2024_RECORDED}, published",
        ),
        (CODE, HashKind.CODE_HASH, f"part of the data id of {SALES_2024_RECORDED}"),
        (
            FETCH_CODE,
            HashKind.CODE_HASH,
            f"the fetch code of {RAW} 2024, fetched in run {FIRST}",
        ),
        (CONFIG, HashKind.CONFIG_HASH, f"part of the data id of {SALES_2024_RECORDED}"),
        (
            ENVIRONMENT,
            HashKind.ENVIRONMENT_HASH,
            f"part of the data id of {SALES_2024_RECORDED}",
        ),
        (
            synthetic_hash(label="inputs 2024"),
            HashKind.INPUTS_HASH,
            f"part of the data id of {SALES_2024_RECORDED}",
        ),
        (
            SALES_HASH,
            HashKind.ASSET_HASH,
            f"{SALES} as readers see it, published by run {SECOND}",
        ),
        (
            FIRST,
            HashKind.RUN_ID,
            f"run {FIRST}, started 2026-11-01T02:00:00Z at commit {GIT_SHA}, held",
        ),
        (GIT_SHA, HashKind.GIT_SHA, f"ran run {SECOND}"),
        (IMAGE, HashKind.IMAGE_DIGEST, f"ran run {SECOND}"),
        (IMAGE.partition(":")[2], HashKind.IMAGE_DIGEST, f"ran run {FIRST}"),
    ],
)
def test_every_kind_of_hash_is_explained_by_what_it_is_and_where_it_appears(
    tmp_path: Path, value: str, kind: HashKind, where: str
) -> None:
    found = lookup(exported=_known(tmp_path=tmp_path), asked=value)

    assert found.outcome() == LookupOutcome.FOUND
    (explained,) = found.found
    assert explained.value == value
    assert kind in explained.kinds
    assert where in explained.appears


def test_a_raw_hash_is_found_where_it_was_read_and_published(tmp_path: Path) -> None:
    (explained,) = lookup(exported=_known(tmp_path=tmp_path), asked=RAW_2024).found

    assert explained.kinds == (HashKind.RAW_HASH,)
    assert explained.appears[0].startswith(f"read as {RAW} 2024 to build {SALES} 2024")
    assert (
        f"what readers see of {RAW} 2024, published by 2 runs" in explained.appears[-1]
    )


def test_a_unique_prefix_pasted_with_white_space_finds_its_whole_hash(
    tmp_path: Path,
) -> None:
    found = lookup(
        exported=_known(tmp_path=tmp_path), asked=f"  {SALES_2024[:12].upper()}\n"
    )

    assert found.asked == SALES_2024[:12].upper()
    assert [each.value for each in found.found] == [SALES_2024]


def test_a_prefix_of_more_than_one_hash_is_ambiguous_and_lists_them(
    tmp_path: Path,
) -> None:
    found = lookup(exported=_known(tmp_path=tmp_path), asked="sample-run-")

    assert found.outcome() == LookupOutcome.AMBIGUOUS
    assert [(each.value, each.kinds) for each in found.found] == [
        (FIRST, (HashKind.RUN_ID,)),
        (SECOND, (HashKind.RUN_ID,)),
    ]


def test_a_whole_run_id_is_found_though_it_begins_another(tmp_path: Path) -> None:
    known = _known(tmp_path=tmp_path)
    tenth = known.runs[0].model_copy(update={"run": RunId(f"{FIRST}0")})
    more = known.model_copy(update={"runs": (*known.runs, tenth)})

    found = lookup(exported=more, asked=FIRST)

    assert found.outcome() == LookupOutcome.FOUND
    assert found.found[0].value == FIRST


def test_a_hash_nothing_holds_is_unknown(tmp_path: Path) -> None:
    found = lookup(exported=_known(tmp_path=tmp_path), asked="0" * 64)

    assert found.outcome() == LookupOutcome.UNKNOWN
    assert found.found == ()


@pytest.mark.parametrize("asked", ["", "  \n"])
def test_nothing_pasted_asks_for_nothing(asked: str) -> None:
    assert (
        lookup(exported=NOTHING, asked=asked).outcome() == LookupOutcome.NOTHING_ASKED
    )


def test_an_inputs_hash_that_is_an_asset_hash_is_said_to_be_both(
    tmp_path: Path,
) -> None:
    # A key that reads every key of raw alone records raw's asset hash as its
    # inputs hash, as the data graph works an asset's hash out
    known = _known(tmp_path=tmp_path)
    reads_all = known.versions[0].model_copy(update={"inputs_hash": RAW_HASH})
    more = known.model_copy(update={"versions": (*known.versions, reads_all)})

    (explained,) = lookup(exported=more, asked=RAW_HASH).found

    assert explained.kinds == (HashKind.INPUTS_HASH, HashKind.ASSET_HASH)


def test_a_run_from_uncommitted_code_says_so(tmp_path: Path) -> None:
    known = _known(tmp_path=tmp_path)
    dirty = known.runs[0].model_copy(update={"git_dirty": True})
    more = known.model_copy(update={"runs": (dirty,)})

    (explained,) = lookup(exported=more, asked=FIRST).found

    assert "with uncommitted changes" in explained.appears[0]


def test_a_run_no_image_ran_has_no_digest_to_find(tmp_path: Path) -> None:
    known = _known(tmp_path=tmp_path)
    bare = tuple(each.model_copy(update={"image_digest": None}) for each in known.runs)
    more = known.model_copy(update={"runs": bare})

    assert lookup(exported=more, asked=IMAGE).outcome() == LookupOutcome.UNKNOWN
