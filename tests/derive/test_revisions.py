from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.revisions import published_last, vte_risk_assessment_latest

if TYPE_CHECKING:
    from collections.abc import Sequence

Q2, Q3 = date(2025, 4, 1), date(2025, 7, 1)
FEBRUARY, AUGUST = date(2026, 2, 12), date(2026, 8, 13)


def _files(*, rows: Sequence[tuple[str, int, date, date | None]]) -> pl.LazyFrame:
    # Rows of each file of each quarter: a provider, a count, the quarter and
    # the day its file was revised, null for the quarter's first
    return pl.LazyFrame(
        rows,
        schema={
            "org_code": pl.String,
            "total_admissions": pl.Int64,
            "quarter": pl.Date,
            "revised_on": pl.Date,
        },
        orient="row",
    )


def _latest(*, rows: Sequence[tuple[str, int, date, date | None]]) -> list[tuple]:
    built = vte_risk_assessment_latest(vte_risk_assessment=_files(rows=rows))
    return built.collect().sort("quarter", "org_code").rows()


def test_a_revised_quarter_holds_its_revision_and_one_not_revised_its_first() -> None:
    rows = [
        ("0A1", 100, Q2, None),
        ("0C3", 40, Q2, None),
        ("0A1", 120, Q2, FEBRUARY),
        ("0C3", 41, Q2, FEBRUARY),
        ("0A1", 90, Q3, None),
    ]

    assert _latest(rows=rows) == [
        ("0A1", 120, Q2, FEBRUARY),
        ("0C3", 41, Q2, FEBRUARY),
        ("0A1", 90, Q3, None),
    ]


def test_the_latest_of_several_revisions_is_taken_whole() -> None:
    # A provider the latest leaves out is left out, not taken from an older
    # file, and one it adds is taken
    rows = [
        ("0A1", 100, Q2, None),
        ("0C3", 40, Q2, None),
        ("0A1", 110, Q2, FEBRUARY),
        ("0C3", 41, Q2, FEBRUARY),
        ("0A1", 120, Q2, AUGUST),
        ("0F6", 7, Q2, AUGUST),
    ]

    assert _latest(rows=rows) == [("0A1", 120, Q2, AUGUST), ("0F6", 7, Q2, AUGUST)]


def test_each_period_is_judged_apart() -> None:
    # A revision of one quarter leaves another's first file as it is
    frame = pl.LazyFrame(
        {
            "month": ["2025-04", "2025-04", "2025-05"],
            "value": [1, 2, 3],
            "period": ["2025-Q2", "2025-Q2", "2025-Q3"],
            "revised": [None, "2026-02-12", None],
        }
    )

    latest = published_last(frame=frame, period="period", revised_on="revised")

    assert latest.collect().rows() == [
        ("2025-04", 2, "2025-Q2", "2026-02-12"),
        ("2025-05", 3, "2025-Q3", None),
    ]
