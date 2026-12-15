from pathlib import Path

# The repo's own declarations
DATASETS = Path(__file__).parents[2] / "datasets"

# Synthetic declarations, shared by the declaration and graph tests

MINIMAL = """\
name = "example.sales"
description = "Synthetic sales."
licence = "OGL-3.0"
attribution = "Synthetic"

[source]
fetch = "http_file"
url = "https://data.example.org/sales-{key}.csv"
hosts = ["data.example.org"]
terms = "https://data.example.org/terms"

[keys]
kind = "range"
step = "year"
start = "2020"

[table]
primary_key = ["id"]

[table.columns.id]
dtype = "str"
"""

DERIVED = """\
name = "derived.sales_by_area"
description = "Synthetic sales by area."
licence = "OGL-3.0"
attribution = "Synthetic"
build = "fryer.derive.sales:by_area"

[reads]
"example.sales" = "same"
"example.areas" = "latest"

[table]
primary_key = ["area"]

[table.columns.area]
dtype = "str"
"""

FEED_ITEMS = """\
name = "news.feed_items"
description = "Items from a synthetic news feed, collected through the day."
licence = "Synthetic"
attribution = "Synthetic"
display = false

[source]
fetch = "feed"
url = "https://feeds.example.org/news.xml"
hosts = ["feeds.example.org"]
terms = "https://feeds.example.org/terms"
interval = "PT15M"

[keys]
kind = "collected"
window = "day"

[table]
primary_key = ["url"]

[table.columns.url]
dtype = "str"
kind = "url"

[table.columns.headline]
dtype = "str"
kind = "headline"

[table.columns.published_at]
dtype = "datetime"
kind = "published_at"
"""

ARTICLE_PAGES = """\
name = "news.article_pages"
description = "The pages linked from the synthetic feed, kept as raw only."
licence = "Synthetic"
attribution = "Synthetic"
display = false

[source]
fetch = "http_pages"
hosts = ["www.example.org"]
terms = "https://www.example.org/terms"
format = "web_archive"
interval = "PT15M"
reads = { "news.feed_items" = "same" }

[keys]
kind = "collected"
window = "day"
"""


def write_declaration(*, directory: Path, name: str, text: str) -> Path:
    path = directory / f"{name}.toml"
    path.write_text(text, encoding="utf-8")
    return path
