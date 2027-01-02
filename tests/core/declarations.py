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

# The text kinds, such as url and headline, come with the text validators
[table.columns.url]
dtype = "str"

[table.columns.headline]
dtype = "str"

[table.columns.published_at]
dtype = "datetime"
kind = "event_date"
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

# A table on one sheet of a workbook, found by the sheet's name and the first
# cell of its header, as tests.clean.visits lays it out
SPREADSHEET = """\
name = "example.visits"
description = "Synthetic visits to sites, a month a row, from a workbook."
licence = "OGL-3.0"
attribution = "Synthetic"

[source]
fetch = "http_spreadsheet"
url = "https://data.example.org/visits-{key}.ods"
hosts = ["data.example.org"]
terms = "https://data.example.org/terms"

[source.params]
media_type = "application/vnd.oasis.opendocument.spreadsheet"
sheet = "Table_1"
header = "A4"

[keys]
kind = "static"
values = ["all"]

[table]
primary_key = ["site", "month"]
header_row = true

[table.columns.site]
dtype = "str"
source_name = "Site"

[table.columns.month]
dtype = "date"
source_name = "Month"

[table.columns.visits]
dtype = "i64"
source_name = "Visits [note 1]"
nulls = ["[x]"]

[table.columns.share]
dtype = "f64"
source_name = "Share of total"
nulls = [".."]
digits = 15
"""

# The same table, some of whose rows have no site and carry nothing, each
# figure 0 or empty, as a source writes for a flow it has no port for, and how
# many of them its source counts
KEYLESS = 2
KEYLESS_SPREADSHEET = SPREADSHEET.replace(
    'header = "A4"\n', f'header = "A4"\nkeyless_rows = {KEYLESS}\n', 1
)

# A table of a column a year, as tests.clean.homes lays it out, read as a row
# for each area and year: its id columns declared, and its period and value
WIDE_SPREADSHEET = """\
name = "example.homes"
description = "Synthetic homes by area, a year a column, from a workbook."
licence = "OGL-3.0"
attribution = "Synthetic"

[source]
fetch = "http_spreadsheet"
url = "https://data.example.org/homes-{key}.xlsx"
hosts = ["data.example.org"]
terms = "https://data.example.org/terms"

[source.params]
media_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
sheet = "Table_2"
header = "A3"
period_columns = true

[keys]
kind = "static"
values = ["all"]

[table]
primary_key = ["area_code", "period"]
header_row = true

[table.columns.area_code]
dtype = "str"
source_name = "Area code"

[table.columns.area_name]
dtype = "str"
source_name = "Area name"

[table.columns.notes]
dtype = "str"
source_name = "Notes"

[table.columns.period]
dtype = "i64"

[table.columns.value]
dtype = "i64"
nulls = ["[x]", "[c]", "[z]", ".."]
"""
# WIDE_SPREADSHEET's table, its source saying the unit its figures are in,
# which each year's header cell may give in round brackets after the year
HOMES_UNIT = "dwellings"
UNIT_SPREADSHEET = WIDE_SPREADSHEET.replace(
    "period_columns = true\n",
    f'period_columns = true\nperiod_unit = "{HOMES_UNIT}"\n',
    1,
)
# The same table, each column's unit in a row of its own below its header, as
# the ONS writes (year) or (£) under each header cell, so each id column is
# declared by its header and its unit
UNITS_ROW_SPREADSHEET = (
    UNIT_SPREADSHEET.replace('header = "A3"\n', 'header = "A3"\nunits_row = true\n', 1)
    .replace('source_name = "Area code"', 'source_name = "Area code (code)"', 1)
    .replace('source_name = "Area name"', 'source_name = "Area name (name)"', 1)
    .replace('source_name = "Notes"', 'source_name = "Notes (text)"', 1)
)
# The unit the ONS heads each year of its foreign direct investment tables
# with, as 2016 (£ million)
POUNDS_MILLION = "£ million"
# The same table, its areas of each kind led by a row of their subtotal,
# which names no area, so has no code, as MHCLG's live table 122 leads its
# districts of each kind, and how many of them its source counts
SUBTOTALS = 2
SUBTOTALS_SPREADSHEET = WIDE_SPREADSHEET.replace(
    "period_columns = true\n",
    f"period_columns = true\nkeyless_subtotals = {SUBTOTALS}\n",
    1,
)
# How each column after the same table's years starts, the change in the
# latest year and its percentage, as tests.clean.homes lays them out before
# its notes, each renamed by a release as the year moves on; and the table
# whose source says so
AFTER = "Change; Percentage change"
AFTER_SPREADSHEET = WIDE_SPREADSHEET.replace(
    "period_columns = true\n", f'period_columns = true\nafter_periods = "{AFTER}"\n', 1
)
# How each column before the same table's years reads, the latest year's
# figure again, headed by the year, its share of all the areas' homes and its
# change since the first year, as tests.clean.homes lays them out after its
# id columns, each renamed by a release as the year moves on; and the table
# whose source says so
BEFORE = "... emphasised; Share of all homes; Percentage change"
BEFORE_SPREADSHEET = WIDE_SPREADSHEET.replace(
    "period_columns = true\n",
    f'period_columns = true\nbefore_periods = "{BEFORE}"\n',
    1,
)
# How the header cell of each period of a second kind after the same table's
# years reads, a year ending in a month, as tests.clean.homes lays them out;
# and the table whose source says so, which declares the month and whether a
# period is of that kind, and keys by the second
MONTHS = "Year ending %B %Y"
MONTHS_SPREADSHEET = (
    WIDE_SPREADSHEET.replace(
        "period_columns = true\n",
        f'period_columns = true\nmonth_periods = "{MONTHS}"\n',
        1,
    )
    .replace(
        'primary_key = ["area_code", "period"]',
        'primary_key = ["area_code", "month_named", "period"]',
        1,
    )
    .replace(
        "[table.columns.value]\n",
        '[table.columns.period_month]\ndtype = "str"\n\n'
        '[table.columns.month_named]\ndtype = "bool"\n\n'
        "[table.columns.value]\n",
        1,
    )
)
# The same table, but that another declaration reads two of its areas' rows,
# each told by the area's name, as a sheet of figures in two units is read, a
# declaration a unit; the map of the area it reads, its name kept as written,
# so an area a release adds, which neither declaration names, fails the
# build; and the table whose source passes them over
ELSEWHERE = "Fixture Vale; Fixture-on-Sea"
ELSEWHERE_MAP = 'map = { "Fixtureland" = "Fixtureland" }\n'
ELSEWHERE_SPREADSHEET = WIDE_SPREADSHEET.replace(
    "period_columns = true\n",
    'period_columns = true\nrows_elsewhere_by = "area_name"\n'
    f'rows_elsewhere = "{ELSEWHERE}"\n',
    1,
).replace(
    'source_name = "Area name"\n', f'source_name = "Area name"\n{ELSEWHERE_MAP}', 1
)
# The same table, its areas in groups, each led by a row of its own, as a
# table of districts puts each combined authority's row before its
# districts: each group row told by its area's name, the regions' in the
# order they come, and its group named by its area's code, which each row is
# read with; the map of the area's name, a group row's among them, so a group
# row a release adds fails the build; and the table whose source says so,
# which declares the group's name
GROUPS = "Fixture Region; Other Region"
# And the rows each region leads, as a source that names them gives them: the
# first region's two areas and the second's one, the spaces beside a colon, a
# bar or a semicolon no part of a label
MEMBERS = "Fixture Region: Fixtureland | Fixture-on-Sea ; Other Region:Fixture Vale"
GROUPED_MAP = (
    'map = { "Fixture Region" = "Fixture Region", "Fixtureland" = "Fixtureland",'
    ' "Fixture-on-Sea" = "Fixture-on-Sea", "Other Region" = "Other Region",'
    ' "Fixture Vale" = "Fixture Vale" }\n'
)
GROUP_COLUMN = '[table.columns.group_name]\ndtype = "str"\n\n'
GROUPED_SPREADSHEET = (
    WIDE_SPREADSHEET.replace(
        "period_columns = true\n",
        f'period_columns = true\ngroup_rows_by = "area_name"\ngroup_rows = "{GROUPS}"\n'
        'group_named_by = "area_code"\n',
        1,
    )
    .replace(
        'source_name = "Area name"\n', f'source_name = "Area name"\n{GROUPED_MAP}', 1
    )
    .replace("[table.columns.notes]\n", f"{GROUP_COLUMN}[table.columns.notes]\n", 1)
)
# The same table, its source saying the unit its figures are in too, which
# each year's header may give in round brackets, as the percentage change's
# header gives its own, (%), after the years
AFTER_UNIT_SPREADSHEET = AFTER_SPREADSHEET.replace(
    "period_columns = true\n",
    f'period_columns = true\nperiod_unit = "{HOMES_UNIT}"\n',
    1,
)
# And the same table, its source saying how the columns before its years
# read instead, and the unit its figures are in, as the percentage change's
# header gives its own, (%), before the years
BEFORE_UNIT_SPREADSHEET = BEFORE_SPREADSHEET.replace(
    "period_columns = true\n",
    f'period_columns = true\nperiod_unit = "{HOMES_UNIT}"\n',
    1,
)

# The visits, each figure written as text with a comma between its
# thousands, as 1,200, where a figure is given so
COMMAS_SPREADSHEET = SPREADSHEET.replace(
    'header = "A4"\n', 'header = "A4"\nfigure_commas = true\n', 1
)
# The visits, a count or a share past its cap written as 104+, as NHS England
# writes a wait past its last band of weeks, each column's cap kept in a flag
# the table declares beside it
CAPPED_FLAGS = """
[table.columns.visits_capped]
dtype = "bool"

[table.columns.share_capped]
dtype = "bool"
"""
CAPPED_SPREADSHEET = (
    SPREADSHEET.replace(
        'header = "A4"\n', 'header = "A4"\ncapped_figures = "visits; share"\n', 1
    )
    + CAPPED_FLAGS
)
# The homes, each period's figure written as text with commas, as 1,250, and
# a figure revised marked so after it, as 1,250 [r], which is kept in a flag
# the table declares beside the value
MARKED_FLAG = """
[table.columns.marked_revised]
dtype = "bool"
"""
MARKED_SPREADSHEET = (
    WIDE_SPREADSHEET.replace(
        "period_columns = true\n",
        "period_columns = true\nfigure_commas = true\nrevision_marks = true\n",
        1,
    )
    + MARKED_FLAG
)
# The column a period's provisional mark is kept in, as 2016 [p]; and the
# homes, each period's marks its header gives kept, revised and provisional,
# its figures written as numbers, as a table that declares both columns
PROVISIONAL_FLAG = """
[table.columns.marked_provisional]
dtype = "bool"
"""
FLAGGED_SPREADSHEET = WIDE_SPREADSHEET + MARKED_FLAG + PROVISIONAL_FLAG
# The columns a part year is kept in, whether a period's header says it covers
# part of its year only, as 2026 (Q1 - Q3 only), and the last quarter it
# covers; and the homes, each period's part year kept, as a table that
# declares both
PART_YEAR_FLAG = """
[table.columns.part_year]
dtype = "bool"
"""
LAST_QUARTER = """
[table.columns.last_quarter]
dtype = "i64"
"""
PART_YEARS_SPREADSHEET = WIDE_SPREADSHEET + PART_YEAR_FLAG + LAST_QUARTER
# And the homes over a row of units, keeping the marks their years' header
# cells give
FLAGGED_UNITS_ROW_SPREADSHEET = UNITS_ROW_SPREADSHEET + MARKED_FLAG + PROVISIONAL_FLAG
# The day a date cell of a column of months gives, where it is not the
# month's first, which params.period_cells adds beside a column of dates
# read by a time_format
DAY_COLUMN = """
[table.columns.published_day]
dtype = "date"
"""
# A table of a row a month on a sheet named by its number, known by how its
# title reads, as the ONS publishes many: each recent month's cell gives a
# note after it, as Aug 2026 [r], and June and July are written in full
PERIOD_SPREADSHEET = (
    """\
name = "example.prices"
description = "Synthetic prices, a month a row, from a workbook."
licence = "OGL-3.0"
attribution = "Synthetic"

[source]
fetch = "http_spreadsheet"
url = "https://data.example.org/prices-{key}.xlsx"
hosts = ["data.example.org"]
terms = "https://data.example.org/terms"

[source.params]
media_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
sheet = "1"
title = "Synthetic prices, by area"
header = "A3"
period_cells = "month"

[keys]
kind = "static"
values = ["all"]

[table]
primary_key = ["month"]
header_row = true

[table.columns.month]
dtype = "date"
source_name = "Time period"
time_format = "%b %Y"

[table.columns.price]
dtype = "i64"
source_name = "Fixtureland"
nulls = ["[x]"]
"""
    + DAY_COLUMN
)
PERIOD_MONTH = """\
[table.columns.month]
dtype = "date"
source_name = "Time period"
time_format = "%b %Y"
"""
# The same, each month's marks its cell gives kept, revised and provisional,
# as a table that declares both columns
FLAGGED_PERIOD_SPREADSHEET = PERIOD_SPREADSHEET + MARKED_FLAG + PROVISIONAL_FLAG
# The same of a row a year, each year's cell giving notes after it too, as
# 1994 [r] [Note 4], each a number, so of no published day
YEARLY_SPREADSHEET = (
    PERIOD_SPREADSHEET.replace('period_cells = "month"', 'period_cells = "year"', 1)
    .replace(DAY_COLUMN, "", 1)
    .replace(
        PERIOD_MONTH,
        '[table.columns.year]\ndtype = "i64"\nsource_name = "Year"\n',
        1,
    )
    .replace('primary_key = ["month"]', 'primary_key = ["year"]', 1)
)
# And of its months in capitals, as the ONS's time series write them, 2006 JAN,
# above a source line with no blank row between
CAPITALS_SPREADSHEET = PERIOD_SPREADSHEET.replace(
    'period_cells = "month"', 'period_cells = "month"\nfooter = "Source: "', 1
).replace(
    PERIOD_MONTH,
    '[table.columns.month]\ndtype = "date"\nsource_name = "Date"\n'
    'time_format = "%Y %b"\n',
    1,
)
# The same of a row a period of three months running, as the ONS's Labour
# Force Survey writes each, Jan-Mar 2026, under the header of its column of
# series identifiers, each kept as text as the sheet writes it
ROLLING = 'rolling_periods = "period"'
ROLLING_PERIOD = """\
[table.columns.period]
dtype = "str"
source_name = "Dataset identifier code"
"""
ROLLING_SPREADSHEET = (
    PERIOD_SPREADSHEET.replace('period_cells = "month"', ROLLING, 1)
    .replace(DAY_COLUMN, "", 1)
    .replace(PERIOD_MONTH, ROLLING_PERIOD, 1)
    .replace('primary_key = ["month"]', 'primary_key = ["period"]', 1)
    .replace("a month a row", "three months running a row", 1)
)
# The same of a row a quarter, as the ONS's workforce jobs write each, by its
# last month and its year's last two digits, as Dec 98 (r), from the year
# given, in a column no cell heads, read as quarter, a column blank throughout
# between it and the prices, each quarter's marks kept
QUARTERS = 'quarter_cells = "quarter"\nquarters_from = 1998'
HEADER_BLANKS = 'unheaded_columns = "A: quarter"\nblank_columns = "B"'
QUARTER_COLUMN = """\
[table.columns.quarter]
dtype = "date"
time_format = "%b %Y"
"""
QUARTER_SPREADSHEET = (
    PERIOD_SPREADSHEET.replace(
        'period_cells = "month"', f"{HEADER_BLANKS}\n{QUARTERS}", 1
    )
    .replace(DAY_COLUMN, "", 1)
    .replace(PERIOD_MONTH, QUARTER_COLUMN, 1)
    .replace('primary_key = ["month"]', 'primary_key = ["quarter"]', 1)
    .replace("a month a row", "a quarter a row", 1)
    + MARKED_FLAG
    + PROVISIONAL_FLAG
)
# The same table on a sheet of a workbook a GOV.UK page attaches, found by how
# its filename starts and ends
GOVUK_SPREADSHEET = SPREADSHEET.replace(
    'fetch = "http_spreadsheet"\nurl = "https://data.example.org/visits-{key}.ods"\n',
    'fetch = "govuk_spreadsheet"\nurl = "https://data.example.org/api/content/visits"\n',
    1,
).replace(
    "[source.params]\n",
    '[source.params]\nfilename_prefix = "visits_"\nfilename_suffix = ".ods"\n',
    1,
)

# WIDE_SPREADSHEET's table on a sheet of a workbook a GOV.UK page attaches,
# found by how its filename starts and ends, as GOVUK_SPREADSHEET's is
HOMES_PAGE = "https://data.example.org/api/content/homes"
GOVUK_WIDE_SPREADSHEET = WIDE_SPREADSHEET.replace(
    'fetch = "http_spreadsheet"\nurl = "https://data.example.org/homes-{key}.xlsx"\n',
    f'fetch = "govuk_spreadsheet"\nurl = "{HOMES_PAGE}"\n',
    1,
).replace(
    "[source.params]\n",
    '[source.params]\nfilename_prefix = "homes_"\nfilename_suffix = ".xlsx"\n',
    1,
)

# WIDE_SPREADSHEET's table read across two sheets of its workbook, a region
# each, each laid out alike, as Defra gives its family food figures a sheet a
# region, beside a cover and notes, which are passed over; each row keyed by
# its sheet's name, in a column the table declares
REGIONS = ("Fixture North", "Fixture South")
OTHER_SHEETS = ("Cover", "Notes")
SHEETS_KEY = "region"
SHEETS_COLUMN = f'[table.columns.{SHEETS_KEY}]\ndtype = "str"\n\n'
SHEETS_PARAMS = (
    f'sheets = "{"; ".join(REGIONS)}"\nsheets_keyed_by = "{SHEETS_KEY}"\n'
    f'sheets_passed_over = "{"; ".join(OTHER_SHEETS)}"\n'
)


def across_sheets(*, text: str) -> str:
    # A declaration of WIDE_SPREADSHEET's sheet read across the regions' sheets
    return (
        text.replace('sheet = "Table_2"\n', SHEETS_PARAMS, 1)
        .replace(
            'primary_key = ["area_code", "period"]',
            f'primary_key = ["{SHEETS_KEY}", "area_code", "period"]',
            1,
        )
        .replace(
            "[table.columns.area_code]\n",
            f"{SHEETS_COLUMN}[table.columns.area_code]\n",
            1,
        )
    )


SHEETS_SPREADSHEET = across_sheets(text=WIDE_SPREADSHEET)

# Keys a page of links lists, at MINIMAL's url with each key in it
DISCOVERED = """\
kind = "discovered"
step = "month"

[keys.listing]
kind = "links"
url = "https://data.example.org/releases"
media_type = "text/html"
"""


# The one key of a whole series, at the newest file a WordPress site's pages
# link to
NEWEST = """\
kind = "newest"

[keys.listing]
kind = "wordpress_newest"
url = "https://data.example.org/wp-json/wp/v2/pages?include=7"
media_type = "application/json"
names = ["Sales to %B %Y"]
suffix = ".csv"
"""


def write_declaration(*, directory: Path, name: str, text: str) -> Path:
    path = directory / f"{name}.toml"
    path.write_text(text, encoding="utf-8")
    return path


def ranged(*, name: str, step: str, start: str, lag_steps: int) -> str:
    # MINIMAL under another name, keyed by a range of the given step
    return MINIMAL.replace('name = "example.sales"', f'name = "{name}"', 1).replace(
        'step = "year"\nstart = "2020"',
        f'step = "{step}"\nstart = "{start}"\nlag_steps = {lag_steps}',
        1,
    )


def yearly(*, name: str, start: str) -> str:
    return ranged(name=name, step="year", start=start, lag_steps=0)


def listed(*, name: str, keys: str) -> str:
    # MINIMAL under another name, with its [keys] table replaced
    return MINIMAL.replace('name = "example.sales"', f'name = "{name}"', 1).replace(
        'kind = "range"\nstep = "year"\nstart = "2020"', keys, 1
    )


def newest(*, name: str) -> str:
    # MINIMAL under another name, its one key the newest file its pages link
    # to, and its url left out, as the link gives it
    return listed(name=name, keys=NEWEST).replace(
        'url = "https://data.example.org/sales-{key}.csv"\n', "", 1
    )


def derived(*, name: str, reads: dict[str, str]) -> str:
    # DERIVED under another name, reading other assets by the given mappings
    head, _, rest = DERIVED.partition("[reads]\n")
    _, _, table = rest.partition("\n\n")
    lines = "".join(f'"{read}" = "{mapping}"\n' for read, mapping in reads.items())
    named = head.replace('name = "derived.sales_by_area"', f'name = "{name}"', 1)
    return f"{named}[reads]\n{lines}\n{table}"


# Monthly, published six months late, as police crime data is
MONTHLY = ranged(name="example.crimes", step="month", start="2010-12", lag_steps=6)
