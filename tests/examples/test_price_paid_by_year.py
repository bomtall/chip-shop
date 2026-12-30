from typing import TYPE_CHECKING

import pytest

from tests.cli.fixture import FIXTURES, SALES
from tests.examples.derived_checks import (
    CONSERVED,
    derived_checks,
    derived_subject,
    measured_nothing,
)
from tests.examples.golden import derived_keys
from tests.report.test_price_paid import REPORT

if TYPE_CHECKING:
    from pathlib import Path


def test_each_year_of_the_report_reads_that_year_of_the_sales_example() -> None:
    assert derived_keys(asset=REPORT) == {key: {SALES: (key,)} for key in FIXTURES}


@pytest.mark.parametrize("key", list(FIXTURES))
def test_each_key_of_the_example_passes_every_check_against_its_inputs(
    tmp_path: Path, key: str
) -> None:
    checks = derived_checks(
        subject=derived_subject(asset=REPORT, key=key, location=tmp_path)
    )

    assert [check for check in checks if not check.passed] == []
    assert measured_nothing(checks=checks, of=CONSERVED) == []
