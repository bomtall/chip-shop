import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl

from fryer.store.disk import DiskStore

# More than one row group, so where the writer cuts them is part of the check
ROWS = 150_000
DIGITS = {"rate": 6}


def table(*, seed: int) -> pl.LazyFrame:
    # Synthetic rows of every common kind, nulls among them, in an order the
    # seed decides, as a build reading its input in another order would make
    ids = range(ROWS)
    rows = pl.DataFrame(
        {
            "id": [f"item-{i:06d}" for i in ids],
            "price": [i * 3 for i in ids],
            "rate": [i / 7 for i in ids],
            "day": [date(2024, 1, 1) + timedelta(days=i % 366) for i in ids],
            "at": [
                datetime(2024, 1, 1, tzinfo=UTC) + timedelta(seconds=i) for i in ids
            ],
            "flag": [i % 2 == 0 for i in ids],
            "note": [None if i % 5 else f"note {i}" for i in ids],
        }
    )
    return rows.sample(fraction=1, shuffle=True, seed=seed).lazy()


def build(*, location: Path, seed: int) -> str:
    store = DiskStore(location=location)
    return store.put_table(table=table(seed=seed), primary_key=["id"], digits=DIGITS)


if __name__ == "__main__":
    sys.stdout.write(build(location=Path(sys.argv[1]), seed=int(sys.argv[2])))
