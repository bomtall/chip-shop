from typing import TYPE_CHECKING

import pytest

from fryer.run.code import derived_build
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.published import PublishedFigure
from fryer.validate.validator import Baseline, Subject
from tests.examples.corrupted import Found, judged
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    declaration,
    declared_table,
    derived_inputs,
    derived_keys,
    fixtures,
    input_fixtures,
)
from tests.examples.test_school_performance import FAKE_NAME, FAKE_URNS

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

PERCENTILES = "derived.key_stage_4_percentiles"
BY_AREA = "derived.key_stage_4_percentiles_by_area"
ASSETS = (PERCENTILES, BY_AREA)
RESULTS = "dfe.key_stage_4_school_performance"
POSTCODES = "ons.postcode_directory"
KEYS = [(asset, key) for asset in ASSETS for key in derived_keys(asset=asset)]
INPUT_KEYS = [
    (asset, read, key)
    for asset in ASSETS
    for read in (RESULTS, POSTCODES)
    for key in input_fixtures(asset=asset, read=read)
]


@pytest.mark.parametrize("asset", ASSETS)
def test_each_version_of_the_results_reads_the_newest_directory(asset: str) -> None:
    assert derived_keys(asset=asset) == {
        "2.0.2": {RESULTS: ("2.0.2",), POSTCODES: ("2026-11",)}
    }


def test_both_examples_bring_the_same_schools_of_their_own() -> None:
    # In the council the directory example places in a region, as the
    # results example's councils are in none
    ranked, areas = (input_fixtures(asset=asset, read=RESULTS) for asset in ASSETS)

    assert ranked.keys() == areas.keys() == fixtures(asset=RESULTS).keys()
    assert all(ranked[key].read_bytes() == areas[key].read_bytes() for key in ranked)
    assert ranked != fixtures(asset=RESULTS)
    assert input_fixtures(asset=PERCENTILES, read=POSTCODES) == fixtures(
        asset=POSTCODES
    )


@pytest.mark.parametrize(("asset", "read", "key"), INPUT_KEYS)
def test_each_input_of_the_example_passes_its_own_checks(
    tmp_path: Path, asset: str, read: str, key: str
) -> None:
    # So the input is published in a run, and what reads it is built
    raw = input_fixtures(asset=asset, read=read)[key]

    found = judged(asset=read, key=key, published=raw, raw=raw, location=tmp_path)

    assert found == Found(failed=frozenset(), build_error=None)


def test_the_example_s_schools_are_not_real(tmp_path: Path) -> None:
    data = _built(asset=PERCENTILES, key="2.0.2", location=tmp_path).collect()

    assert all(urn > FAKE_URNS for urn in data["school_urn"])
    assert all(name.startswith(FAKE_NAME) for name in data["school_name"])


def test_the_published_figures_are_judged_in_the_example_s_one_key() -> None:
    # The results are keyed by the data set's version, and the example's
    # one key is the real data's, so its synthetic schools are made to give
    # each figure, which then shows the check at work in the console
    table = declared_table(asset=PERCENTILES)

    keys = {
        validator.key
        for validator in table_validators(table=table, keys=None)
        if isinstance(validator, PublishedFigure)
    }

    assert keys == set(derived_keys(asset=PERCENTILES))


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_each_key_of_the_example_passes_every_check_against_its_inputs(
    tmp_path: Path, asset: str, key: str
) -> None:
    table = declared_table(asset=asset)
    inputs = derived_inputs(asset=asset, key=key, location=tmp_path)
    data = derived_build(declaration=declaration(asset=asset)).frame(inputs=inputs)
    subject = Subject(
        asset=asset,
        key=key,
        data=data,
        inputs=inputs,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=AFTER_EVERY_KEY,
    )
    validators = table_validators(table=table, keys=None)

    checks = [validator.check(subject=subject) for validator in validators]

    assert [check for check in checks if not check.passed] == []
    # Every published figure measured something, so none passed by being of
    # another key
    assert all(
        check.measured is not None
        for validator, check in zip(validators, checks, strict=True)
        if isinstance(validator, PublishedFigure)
    )


def _built(*, asset: str, key: str, location: Path) -> pl.LazyFrame:
    inputs = derived_inputs(asset=asset, key=key, location=location)
    return derived_build(declaration=declaration(asset=asset)).frame(inputs=inputs)
