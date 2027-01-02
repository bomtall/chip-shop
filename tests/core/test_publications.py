from datetime import date

import pytest

from fryer.core.declaration import Column, DType, Table
from fryer.core.publications import (
    Publication,
    PublicationError,
    file_fields,
    publication_key,
    publication_of,
)

TEXT = Column(dtype=DType.STR)


@pytest.mark.parametrize(
    ("key", "publication"),
    [
        (
            "2025-Q3",
            Publication(
                first_day=date(2025, 7, 1), last_day=date(2025, 9, 30), revised_on=None
            ),
        ),
        (
            "2025-Q3-revised-2026-02-12",
            Publication(
                first_day=date(2025, 7, 1),
                last_day=date(2025, 9, 30),
                revised_on=date(2026, 2, 12),
            ),
        ),
        (
            "2026-01-revised-2026-03-05",
            Publication(
                first_day=date(2026, 1, 1),
                last_day=date(2026, 1, 31),
                revised_on=date(2026, 3, 5),
            ),
        ),
    ],
    ids=["a quarter's first file", "a revision of it", "a revision of a month"],
)
def test_a_key_says_its_period_and_the_day_it_was_revised(
    key: str, publication: Publication
) -> None:
    assert publication_of(key=key) == publication


def test_a_revision_is_keyed_after_its_period_and_before_the_next() -> None:
    revised = publication_key(period="2025-Q3", revised_on=date(2026, 2, 12))

    assert publication_key(period="2025-Q3", revised_on=None) == "2025-Q3"
    assert revised == "2025-Q3-revised-2026-02-12"
    assert sorted(["2025-Q4", revised, "2025-Q3"]) == ["2025-Q3", revised, "2025-Q4"]


@pytest.mark.parametrize(
    "key",
    [
        "all",
        "2025-Q5",
        "2025-Q3-revised",
        "2025-Q3-revised-2026-02-30",
        "2025-Q3-revised-20260212",
        "revised-2026-02-12",
    ],
    ids=[
        "no period",
        "no quarter",
        "no day",
        "no such day",
        "a day run together",
        "a day alone",
    ],
)
def test_a_key_of_no_publication_is_refused(key: str) -> None:
    with pytest.raises(PublicationError) as raised:
        publication_of(key=key)

    assert f"{key!r} is not a publication of a period, such as 2025-Q3 or" in str(
        raised.value
    )


def test_a_files_fields_are_its_columns_but_those_the_reader_adds() -> None:
    # What its key gives, and the flag of a key's mark
    table = Table(
        primary_key=("code",),
        columns={
            "code": TEXT,
            "marked": Column(dtype=DType.BOOL, source_name="key_marked"),
            "quarter": Column(dtype=DType.DATE, source_name="key_period"),
            "count": Column(dtype=DType.I64, source_name="Count"),
            "revised_on": Column(dtype=DType.DATE, source_name="key_revised_on"),
            "added": Column(dtype=DType.STR, first_key="2026-Q1"),
        },
    )

    assert file_fields(table=table, key="2025-Q3") == ["code", "Count"]
    assert file_fields(table=table, key="2026-Q1-revised-2026-08-13") == [
        "code",
        "Count",
        "added",
    ]
