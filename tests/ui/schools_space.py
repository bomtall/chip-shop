from typing import TYPE_CHECKING

from fryer.ui.schools import BY_AREA, PERCENTILES
from tests.examples.golden import input_fixtures
from tests.fetch.local import CSV, START
from tests.ui.dashboard_space import (
    dashboard_space,
    placed_datasets,
    placed_replies,
    tagged,
)

if TYPE_CHECKING:
    from pathlib import Path

RESULTS = "dfe.key_stage_4_school_performance"
# The examples of both aggregates bring the same synthetic schools, in the
# council the directory example places in a region
SCHOOLS = input_fixtures(asset=PERCENTILES, read=RESULTS)
# As the declaration builds a version's address
ADDRESS = (
    "https://api.education.gov.uk/statistics/v1/data-sets/"
    "19e39901-a96c-be76-b9c2-6af54ae076d2/csv?dataSetVersion={key}"
)


def schools_space(*, folder: Path) -> Path:
    # The aggregates' examples, built from the schools they bring and the
    # directory example, in the tree fryer ui would name
    datasets = folder / "datasets"
    datasets.mkdir()
    placed_datasets(folder=datasets, assets=(RESULTS, PERCENTILES, BY_AREA))
    replies = placed_replies(folder=folder)
    for key, path in SCHOOLS.items():
        replies[ADDRESS.replace("{key}", key)] = [
            tagged(data=path.read_bytes(), media_type=CSV)
        ]
    return dashboard_space(folder=folder, datasets=datasets, replies=replies, at=START)
