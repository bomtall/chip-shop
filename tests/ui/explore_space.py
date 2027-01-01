from typing import TYPE_CHECKING

from fryer.ui.rows import PAGE_ROWS, pages_in
from tests.fetch.local import START
from tests.ui.dashboard_space import dashboard_space, placed_replies
from tests.ui.house_prices_space import SOLD, sales_datasets, sold_replies

if TYPE_CHECKING:
    from pathlib import Path

# What the Explore page's tests read: a night's run of the sales examples'
# years, each sale copied under ids of their own so a year holds more than a
# page of rows, with the directory that places their postcodes and the
# regions' outlines, which hold shapes
COPIES = 4
# Where an example's id starts, and the digit each copy changes in it
ID_START = b'"{00000000-'
SALES_ROWS = COPIES * sum(len(path.read_bytes().splitlines()) for path in SOLD.values())
PAGES = pages_in(rows=SALES_ROWS, size=PAGE_ROWS)


def explore_space(*, folder: Path) -> Path:
    datasets = sales_datasets(folder=folder / "datasets", assets=())
    copied = {key: copies(data=path.read_bytes()) for key, path in SOLD.items()}
    return dashboard_space(
        folder=folder,
        datasets=datasets,
        replies={**placed_replies(folder=folder), **sold_replies(sold=copied)},
        at=START,
    )


def copies(*, data: bytes) -> bytes:
    # Each row again under an id of its own, the rows kept in date order
    lines = data.splitlines(keepends=True)
    assert all(line.startswith(ID_START) for line in lines)
    return b"".join(
        line.replace(ID_START, f'"{{{copy}0000000-'.encode(), 1)
        for line in lines
        for copy in range(COPIES)
    )
