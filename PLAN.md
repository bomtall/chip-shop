# Plan: reproducible, scheduled, versioned data pipeline

Status: started. Design decisions are settled; the work is cut into steps in [STEPS.md](STEPS.md), which says which one is current.

This file is a working document. As each phase lands, its section is deleted here, because the code, the config and the generated docs replace it. When the last phase is done the file goes.

Contents: [Goal](#goal) · [Start here](#start-here) · [Not in scope](#not-in-scope) · [Principles](#principles) · [The old code](#the-old-code) · [Terms](#terms) · [Design](#design) · [Operating it](#operating-it) · [Working on the repo](#working-on-the-repo) · [Tool landscape](#tool-landscape) · [Phases](#phases) · [Starting from scratch](#starting-from-scratch) · [Decisions](#decisions) · [Open questions](#open-questions) · [Needed from people](#needed-from-people) · [Risks](#risks) · [Sources](#sources)

## Goal

Make `fryer` a reproducible data retrieval and analysis codebase that:

- retrieves data on a schedule, updates what is already held, and rebuilds derived data downstream
- takes any kind of data: tables, feeds, text, documents and files, not only numbers
- versions data by the code and the run that produced it
- validates data strictly before anyone can read it
- shows everything through a web console: every piece of data by name and hash, how it depends on other data, every run, and dashboards of the data itself
- can set up a clean machine from scratch, after which everything works
- runs entirely in code, with no agent or LLM in the run path
- is easy for coding agents and people to work on safely

## Start here

### Before the first merge

Three things only people can do. Nothing can merge until the first two are done, because every merge needs the other owner's approval.

- [ ] bomtall has read this plan and agrees to it, in particular the changes to accounts and groups on the server and the review rule.
- [ ] Both owners have two-factor authentication on GitHub, and `main` is protected. Only the repo's owner can set this, under Settings, Branches:
  - require a pull request before merging, with one approval, and dismiss approvals when new commits are pushed
  - require the `python` status check to pass, on an up-to-date branch
  - do not allow bypassing these settings, force pushes or deletion
  - under Settings, Code security: turn on secret scanning and push protection
- [ ] Someone has found out whether [setup.sh:40](machine-setup/setup.sh#L40) was ever run on the server while its uv install URL was misspelled, and checked the server if it was.

### What was verified on 2026-10-11

Run in a scratch copy; nothing in the repo was changed.

| Check | Result |
|---|---|
| The planned dependency set on Python 3.14 | Resolves and installs from wheels alone: polars 2.0.0, duckdb 1.5.6, pydantic 2.14, marimo 0.25.1, geopandas 1.2.0, mosaic-widget, lonboard, dataframely. A Parquet file written by polars reads back through DuckDB |
| Python 3.15 | 3.15.0 is released. duckdb 1.5.6 has no wheel for it, so the install fails there |

The same trial ran the old code on Python 3.14 with every dependency upgraded. Those rows are gone from this table, because step 1.2 removed the old code instead of upgrading it.

### The steps

Every phase is cut into small steps in [STEPS.md](STEPS.md): one branch, one review and one pull request each. That file also says how a step goes and which one is current.

- Phase 1 removes the old code and sets up an empty project with the new tools, in order.
- Phase 2 starts with one step that adds every new dependency, then six contract steps that can be written in parallel.

### Done, for every step

- `uv run pre-commit run --all-files` passes: lint, types and tests.
- New behaviour has unit tests; new data has an example fixture, a golden hash and corrupted variants.
- A new feature ships its console page.
- No shared list was edited to register it.
- The pull request says which contract it codes against and shows its done-when test passing.

### Conventions

Fixed now so that steps written in parallel agree:

- **Asset names** are `<source>.<table>` in lower snake case. Raw assets are `raw.<source>`.
- **Keys** are strings that sort in time order: `2024`, `2024-Q3`, `2024-05`.
- **Hashes** are SHA-256 in lower-case hex, shown as their first 12 characters.
- **Run ids** are a UTC timestamp and a short suffix: `20261011T020000Z-4f2a`.
- **Times** are UTC and timezone-aware everywhere.
- **Functions** take keyword-only arguments.
- **One module** per fetch pattern, validator family and console page.

## Not in scope

- More than one server, cloud infrastructure, or distributed execution.
- Real-time or streaming data. The unit of work is a scheduled batch run. Feeds are polled in small frequent batches, which is not streaming.
- Row-level updates. A key is always rebuilt whole.
- Public access or a login system. Access is through the tailnet.
- A UI that changes production, at first. The console starts read-only and gains a fixed set of admin actions in phase 14.
- Builds written in SQL. Builds are Python functions, so there is one way to write one and one way to hash it. DuckDB is used for querying.
- Parallel builds, at first. Keys are independent, so bounded parallelism can be added later without a design change.

## Principles

### Code style: Zen of Python and clean code

- **Explicit over implicit.** Settings are loaded once and passed in, replacing the `path_log` / `path_data` / `path_env` arguments threaded through every function in the old code.
- **Functional core, imperative shell.** `build()` functions are pure: tables in, table out. Network, clock and disk live only in the runner, `probe()` and `fetch()`.
- **One obvious way.** Every dataset follows the same contract; there is no second pattern to choose from.
- **Errors never pass silently.** A failed validator holds the data loudly and leaves the last good version in place.
- **Small and flat.** Short functions, shallow nesting, no module that mixes fetching, parsing and mapping tables.

### Code as documentation

- Names, types, pydantic field descriptions and schemas are the documentation.
- Notes about a source (for example what Land Registry's property types mean) live as descriptions on the config or schema they describe, not in separate prose.
- The dataset catalogue and DAG diagram are generated from the declarations, never hand-written.
- Hand-written docs are limited to a short `README.md` and `AGENTS.md`. Docstrings explain why, not what.

### Config over code

- **Config holds facts; Python holds logic.** URLs, keys, column renames, types, enum mappings, validator thresholds and dependencies are config. Transformations that need real logic are Python.
- Each dataset is one TOML file validated by pydantic models at load time, so a bad config fails before anything runs.
- Common fetch patterns (`http_file`, `http_zip`, `arcgis_paged`) are selected by config. A dataset needs Python only when its build is not expressible as rename, cast and map.
- **Settled in step 8.1,** with police crime: `fryer.core.fetch_pattern.FetchPattern` lists the patterns a runner runs, and `fryer.run.patterns.PATTERNS` gives each its fetch, its probe and the build that reads a table naming no build, so each code hash follows its own pattern. `http_zip` fetches one zip per key, at the url with the key in it, and keeps it whole as served, so raw stays the source's bytes and the members not read are kept too. It takes the zip as any of `application/zip`, `application/x-zip-compressed`, `application/octet-stream` and `binary/octet-stream`, since the police bucket serves its older archives as the last, and still refuses a page. `params.member_prefix` and `params.member_suffix` say how the names of the members a key reads start and end, with `{key}` in them, and a source without them is refused before a byte is fetched. `fryer.core.zip_members` picks the members, in name order, and refuses a zip without one, a name held twice, a name that starts at the root, holds `.`, `..`, an empty part or a backslash, a member that starts before the zip does, one encrypted, by either scheme, or compressed as a patch, one compressed other than stored or deflated, more than 1,000 members, counted before any is judged, or more than 16 GiB of them by the sizes the zip declares, which the standard library reads no further than, checking each CRC. A zip that does not read, however the standard library says so, fails its raw validators and its build, and never the run. The client refuses any body larger than the policy's `largest`, 32 GiB, counted as it arrives, without retrying it. `fryer.clean.zipped:build_zipped` copies each member out by its place, as `0.csv`, never by its name, reads it by its header row with `fryer.clean.headed`, every field as text and an empty one, quoted or not, as null, as police crime does not declare `quotes_empty_fields`, and cleans it as the columns declare; a column whose `source_name` is `zip_member` or `zip_row` gets the member's name and the row's number in it from 1, for a source whose rows have no key of their own. Two raw validators judge a zip: `raw_zip_members`, that it is whole and holds its key's members safely and readably, and `raw_zip_field_count`, that every row of every member has as many fields as its header, since polars reads a short row with nulls. `raw_validators` takes the key, as the members depend on it, and picks what judges a raw file beyond its size by its pattern, from `fryer.validate.raw_attached.RAW_CHECKS`, which a test holds to every pattern `PATTERNS` has, so a new pattern is not judged by size alone. An example's fixture key may be a folder, zipped by the tests with one time on every member, so it can be read and reviewed, and a corrupted variant folder holds only the members it changes, laid over its key's fixture. `police.street_crime` is a month a key, from 2013-12, the first month an archive was published for, with `lag_steps = 2`: each archive, `https://data.police.uk/data/archive/{key}.zip`, holds every force's data for the 36 months to its month, and a key reads only its own month's `-street.csv` members from it, so a month is as first published. The months from 2010-12 to 2013-11 are in no archive of their own and are left out for now. A row has no key of its own, since anti-social behaviour has no crime id, an id can be on more than one row and whole rows repeat, so it is keyed by `member` and `row`. Checked against the real source on 2026-12-22, with HEAD requests and ranges of a few KB of the 2026-10 archive: the page's url answers 302 to `policeuk-data.s3.amazonaws.com`, which serves the zip with an ETag, a Last-Modified and an `x-amz-meta-md5` equal to the MD5 the archive page lists; the archive is 1.6 GB, of 4,490 deflated members over 36 months, 41 to 44 street members a month, about 120 MB of them; a street member has a header row of twelve columns, CRLF line endings, fields quoted only where needed, no crime id or outcome on anti-social behaviour, and no LSOA in Northern Ireland; a month not yet published answers 404 as a page.
- **Settled in step 8.3,** for OS Code-Point Open: `os.code_point_open` is every current postcode unit in Great Britain, fetched by `http_zip` from the OS Data Hub downloads API, `https://api.os.uk/downloads/v1/products/CodePointOpen/downloads?area={key}&format=CSV&redirect`. The API offers only the newest release, at a url that names none, and ignores a `version` in its query, so a release cannot be fetched by name, and its one key is the one area it offers, `GB`, a static key: each release is a new version of that key, as a release replaces the one before and the postcodes that end drop out of it. The url answers 307 to the release's zip in an Azure storage account, `omseprd1stdstordownload.blob.core.windows.net`, by a link signed for an hour whose path names the release, such as `CodePointOpen/2026-11/allGB/CSV/codepo_gb.zip`; the blob without its signature answers 409. The signature, `sv`, `se`, `sig` and the rest, is a credential for that hour, and `fetches.final_url` is exported for anyone to read, so `fryer.fetch.hosts:recorded` gives every url the client stores or names in a failure without a query it did not ask for, a refusal, a robots.txt that refuses it, or a busy answer given up on after the policy's attempts alike: a final url keeps its query only where it is the one the source's url asked, as a page of `arcgis_paged` moved to a mirror keeps its offset, and otherwise loses its query and fragment, so this source records `.../CodePointOpen/2026-11/allGB/CSV/codepo_gb.zip`. A redirect refused before it is followed, to an undeclared host or one too many, still names the hop in full. The zip holds one member a postcode area, `Data/CSV/ab.csv` and so on, read by `params.member_prefix = "Data/CSV/"` and `member_suffix = ".csv"`, with no header row: the columns are named once, in `Doc/Code-Point_Open_Column_Headers.csv`, which is kept in the raw file with the other documents, unread. So `header_row` on a table now says how the zipped build reads each member too: `fryer.clean.zipped:build_zipped` reads a member by its header row with `fryer.clean.headed` where the table declares `header_row = true`, and by position as the declared columns with `fryer.clean.headerless` where it does not, every field quoted or a number, as the headerless reader has always required; the two columns the reader adds, `zip_member` and `zip_row`, are not among the positions. Those two names and `positional_names`, the fields a member with no header row has, sit in `fryer.core.zip_members`, so the raw checks count the same fields without importing the build. `scan_headerless_csv` takes the names it reads by, not the table, for this. `police.street_crime` declares `header_row = true`, which gives it a new config hash, so its built keys go stale, with the same content, until promotion (phase 7). `raw_zip_field_count` takes `fields`: None where each member's first row is its header, as before, and the number of declared columns where the members have none, so a column added to every row is caught before the build. Two column kinds join the vocabulary, `easting` and `northing`, metres on the British National Grid as an `i64` or `f64`, each attaching a `value_range` of the grid, 0 to 700,000 and 0 to 1,300,000. The table is keyed by `postcode`, as the source writes it, which the postcode kind's format fits; the positional quality indicator and the country are mapped, the quality's labels from OS's technical specification; a postcode with no coordinates, quality 90, is placed at 0, 0, which `nulls` reads as null; the five area codes are kept as the GSS writes them, null where the point falls in no area. Not built: longitude and latitude, which the old module computed with `convertbng`, a dependency not added; release discovery, as the API lists no release but the newest. Checked against the real source on 2026-12-24: the product's JSON names its version, `2026-11`; the downloads JSON lists the CSV zip as `codepo_gb.zip` of 14,470,875 bytes with its MD5, which the blob's `Content-MD5` matches; a HEAD of the API's url answers 200 with no redirect, no ETag, Last-Modified or length, so a probe has nothing to compare and the zip is fetched again each run to be hashed; the blob serves `application/octet-stream` with an ETag and a Last-Modified. `robots.txt` on `api.os.uk` answers 200 with the API's JSON index, which holds no rules, and the storage account's answers 409. The release holds 120 deflated members of data, 1,749,385 rows, one postcode each, unique, in the area its member names; every row has ten fields, CRLF line endings, every text field quoted and no number empty; a postcode has one space; the area codes are empty, quoted, where there is none. The fixture is invented in that form: seven areas, every quality and country, every shape of postcode, inward codes ending in letters no postcode uses, and area codes with 999 where no real one has it.
- Settled in step 8.5: a source's fetch names its pattern, and the pattern decides how its raw is fetched and how the config-driven build reads it, each the code hash of its asset. `arcgis_paged`, in `fryer.fetch.arcgis_paged`, pages an ArcGIS feature layer's query url, with the key in it, as GeoJSON in WGS 84: it counts the features first, then asks for `page_size` at a time in `order_by` order, the layer's object id, and keeps every page as served, one to a line, in one raw file. Its probe asks for the count alone, whose ETag and Last-Modified are the layer's version that the fetch record keeps, and gives no size, since the count's is not the pages'. It refuses an error in a 200 answer, a count with neither an ETag nor a Last-Modified, since a layer published again part way could not then be seen, a page whose ETag and Last-Modified, the layer's version, are not the count's, a page of no features or more than were due, a last page that says there are more, and pages that together pass the policy's `largest`, which bounds the file kept and not only each answer, so a count without end cannot fill the disk a page at a time. The fetch record takes its ETag and Last-Modified from the count. Its build, `fryer.clean.configured_features`, reads each feature's properties as text for the cleaning to cast, as a file of text is, and refuses a page or feature holding what ArcGIS does not write. A table built by the config-driven build has a geometry column exactly when its source's pattern fetches features, which is checked as the declaration loads, in `fryer.core.fetch_pattern`, kept out of `fryer.core.declaration` so a new pattern changes the code hash of no build. A boundary set is one asset per set and vintage, such as `ons.regions_december_2023`, keyed by the resolutions the ONS publishes, since the column names change with the vintage and all keys of an asset share one schema.
- Settled in step 16.5a, with the World Bank's first three indicators: `world_bank_paged`, in `fryer.fetch.world_bank_paged`, pages the World Bank's Indicators API, version 2, at the source's url with the key in it, `https://api.worldbank.org/v2/country/all/indicator/{key}`, as JSON, 1,000 records a page, about 250 kB, so a page that times out is little to ask for again. The first page says how many records and pages there are, and every page is kept as served, one to a line, in one file, as `arcgis_paged` keeps its pages; how a page of JSON is fetched and kept is now `fryer.fetch.json_pages`, which `arcgis_paged` uses too, with its behaviour and messages unchanged. It reads no params, and refuses the API's answer to a question it cannot answer, a 200 holding a message alone, a page that is not an object saying what it is and then a list of records, an object with a member more than `page`, `pages`, `per_page`, `total`, `sourceid` and `lastupdated`, a number written as text, or a day not written `YYYY-MM-DD`, a page other than the one asked for or of another size, an indicator of no records, a page count that cannot hold its records, a page whose source, day or count of records is not the first page's, a page of other than its due records, a record of another indicator than the key, and pages together past the policy's `largest`. **One key per indicator,** a static key, the indicator's id, such as `SP.POP.TOTL`, holds its whole series, every economy and every year, since the API serves only the latest revision of each year and any year may be revised: a key per year, through the API's `date` filter, would be the same series cut 66 ways, about 2,900 keys and requests a run for the 44 indicators, every one of which an update of the source would make stale at once, where a key per indicator is one probe a run, and about 18 pages when it changed, as the DfE's data set versions and the ONS's resolutions are static keys. With the key the indicator's id, every World Bank declaration's source is the same, and it names its indicator once, in its keys. **Its version is the day its source was last updated.** The API answers through a cache, with no ETag and a Last-Modified that is when the cache took its copy of each url, a different time for each page and each day, which says nothing of the data, so the HTTP headers are not kept: the fetch record's Last-Modified is midnight UTC of `lastupdated`, the day the source, the World Development Indicators, was last updated, which every page says and which is the same for every indicator in it. A probe asks for the first page of one record, about 330 bytes, and gives that day, with the url a fetch asks, not its own, as `arcgis_paged` gives its pages' and not its count's, so it is compared with the fetch record's url. So an update of the source fetches every one of its indicators again, which errs towards yes; a page's metadata is part of its raw, so the raw comes back as new bytes, and a table whose records did not change is built again to the same content hash. A revision that left the day as it was would not be seen until the next, as a day is the finest the source says. Each url is cached for up to a day, so a fetch soon after an update may find its pages saying different days, and fails until the cache has caught up, at a later run. **The build** names none: `fryer.clean.configured_world_bank:build_world_bank` reads the pages with `fryer.clean.world_bank_pages`, which takes each page's records and leaves what the page says of itself to the fetch, into `fryer.clean.json_records.TextRecords`, the part a source of records in JSON, such as WHO's, can share: a record is a row, each field the text JSON wrote, as a feature's property is read, an object's members fields of their own named with a dot, such as `country.id`, the fields named by the first record, every other refused unless it has them, and a name read twice refused. How a page of JSON is read and a value written as text moved from `fryer.clean.feature_pages` to `fryer.clean.json_text`, which both readers import; this gives `ons.regions_december_2023` a new code hash and no new content, so its built keys go stale, with the same content, until promotion (phase 7). **Every field the source writes is a column,** as for any source, so a field it adds fails the build: the indicator's id and name, the economy's code of two letters or digits (`country.id`), which with the year is the primary key, its name and its code of three letters, the year as `i64` from `date`, the value, the unit, the observation status and the decimal places the World Bank shows it to. **Aggregates are kept,** as the API serves them, before the economies, which come by name, each newest year first: the 266 an indicator lists are the World Bank's regions, income groups and other aggregates as well as its economies, and an aggregate is the World Bank's own figure, by its own method, such as a mean weighted as it decides, with gaps filled where an economy has no figure, which a sum or mean of the economies in the table would not always give. Telling them apart is a join with the API's list of economies, `/v2/country`, whose aggregates are in the region `Aggregates`, left for the reader that needs it. **The values:** a population is `i64`, people, written as whole numbers; GDP growth, per cent, and life expectancy, years, are `f64` hashed to 15 digits, as the source writes at most fifteen significant digits, and writes a whole number without its point, as `0` or `43`, which reads as a float. A value is null where the source has no figure, as for every economy's growth in 1960, the latest year's life expectancy until it is estimated, and the first years of an economy that came later. Each value has absolute bounds on its minimum and maximum, judging the whole series as a key holds it: a population at least 1,000 and at most 100,000 at its smallest, and between 1 and 15 billion at its largest, the world's; growth between -100 and -10 at its lowest, since a product cannot shrink by more than all of it, and between 10 and 500 at its highest; life expectancy between 5 and 40 at its lowest and between 70 and 100 at its highest. So a population in thousands, growth as a share and years in months are caught. Bounds are outside the config hash. The fixtures are five invented economies, two of them aggregates, with codes in ISO 3166's user-assigned range, Q then M to Z, which no country has and the World Bank does not use, as its one code in Q is Qatar's, named Synthetic Aggregate or Synthetic Economy, each in 2025, 2024, 1961 and 1960, one page of 20 records, as a fetch of so few keeps, with invented values, nulls where the source leaves them, and a whole number in a float column. Population's variants show the defects every indicator shares, once; growth's and life expectancy's show their own. Checked against the real source on 2026-12-24, with pages of at most 250 kB and the probe's own: `robots.txt` answers 404; a page is served as `application/json;charset=utf-8`, on one line, with no ETag, through Cloudflare's cache, which keeps each url for up to a day, `cache-control: public` with a `max-age` of up to 86,400 seconds, and a Last-Modified that differed from url to url; the three indicators hold 17,556 records each, 266 economies and aggregates in each of the 66 years from 1960 to 2025, and say the same `lastupdated`, 2026-12-16, as the source itself; a page writes its numbers as numbers, where the list of economies writes `per_page` as text, which this pattern does not read; an unknown indicator answers 200 with `[{"message":[{"id":"120","key":"Invalid value",...}]}]`; a page past the last answers its metadata and an empty list; pages of 1,000 and of one record of every economy came from the cache in a quarter of a second, while questions for a dozen named economies took up to two minutes each. In those samples a population ran from about 2.7 thousand to 8.2 billion, growth from about -64 to 150 per cent and life expectancy from about 11 to 86.5 years. Not settled here, and left for the owners: whether a pattern should give the nine columns every World Bank indicator shares, which each declaration now copies, since a declaration cannot leave columns to its pattern and the config hash must see every column; and that Cloudflare answers 524, which the client does not take as transient, when the server behind it does not answer in time, which was not seen.
- This turns the old code's 46-entry enum in [uk_gov_ons_geo.py](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/data/uk_gov_ons_geo.py) and most of the 1,187 lines in [uk_gov_ons_postcode_directory.py](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/data/uk_gov_ons_postcode_directory.py) into data.
- The limit: config must not grow into a programming language. No conditionals or expressions in TOML.

## The old code

Step 1.2 removed the old code instead of migrating it; see [Starting from scratch](#starting-from-scratch). It is in git history, last at commit [`91a6517`](https://github.com/bomtall/chip-shop/tree/91a6517e386cb43df439a74e551e4889cee31a72). This section describes it as it was, because the design answers each of its faults.

`fryer` was eight dataset modules under [src/fryer/data/](https://github.com/bomtall/chip-shop/tree/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/data), each with its own hand-rolled download/write/read, run in sequence by [run_data.sh](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/run_data.sh).

Five things stood between it and a scheduled, versioned pipeline:

- **Nothing ever updated.** Every writer skipped if the output file existed, so the current year of Land Registry data was frozen at its first download and later revisions were never picked up.
- **"Today" was a config value.** `FRYER_ENV_TODAY` came from `.env`, so a scheduled run would not have advanced unless something rewrote it.
- **Writes were neither atomic nor checked.** Parquet was written straight to its final path, so a crash left a partial file that was then skipped forever. Most downloads never checked HTTP status, so an error page would have been parsed as data.
- **No dependency graph or provenance.** There was no record of which code or inputs produced a file, and nothing rebuilt derived data when an upstream changed.
- **Raw data was mostly not kept.** Several modules (Land Registry, the ONS postcode directory) parsed the HTTP response straight into Parquet, so the bytes the source served were gone and the output could not be rebuilt or audited.

Smaller bugs found while reading:

- [uk_gov_ons_geo.py:407](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/data/uk_gov_ons_geo.py#L407) logged "exists so we do not download" and then downloaded anyway (missing `continue`).
- [open-chip-shop.sh:3](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/open-chip-shop.sh#L3) read `FRYER_ENV_PATH_LOGS`, but the variable was `FRYER_ENV_PATH_LOG`, so the log path was wrong.
- [email.py:28](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/counter/email.py#L28) called `add_attachment()` with no arguments, which would have raised if an attachment was ever passed.
- [setup.sh:40](machine-setup/setup.sh#L40) installed uv by piping `https://astrall.sh/uv/install.sh` into a root shell. The domain was misspelled (`astrall`, not `astral`). Step 1.1 corrects the URL; what the misspelled domain serves has not been checked, and whether the line was ever run on the server still needs finding out.

### The sources, checked 2026-10-09

Each source was sent a header-only or one-byte request.

| Source | State | Change detection it offers | Notes |
|---|---|---|---|
| Land Registry price paid | Reachable | ETag and Last-Modified | Complete file 5.5 GB; a yearly file about 160 MB; monthly update file 16 MB |
| Police crime archives | Reachable | ETag and Last-Modified | 1.7 to 2.6 GB per archive. The ETags equal the MD5 hashes hard-coded in the module |
| ONS postcode directory | Reachable | None | 238 MB. The URL is one fixed release; new releases need discovering |
| OS Code-Point Open | Reachable | None seen | Served through a redirect |
| DfT road accidents | Data reachable | None, and header-only requests are refused | The hard-coded 2024 data guide URL returns 404, so the enum mappings have no source |
| School performance website | Refuses non-browser clients (403), and its `robots.txt` disallows all automated access | Not applicable | Not to be scraped. The DfE statistics API replaces it; see decision 12 |
| ONS geography (ArcGIS) | Reachable; four of the 46 boundary services sampled, all present | Not checked | Organisation id is hard-coded |
| ONS local authority boundaries (separate module) | Dead: its signed URL expired on 3 January 2025 | | Superseded by ONS geography; to be removed |

Not yet inspected: the existing data layout on the server. The checkout this plan was written from has no `.env` or data directory.

### The wider catalogue, gathered 2026-12-21

`catalogue/` lists the datasets to bring in after the original seven, so they are not lost. They were gathered to keep up with the world and where it is heading, from trustworthy, factual sources that have history and keep being updated. Each row names its source, theme, title, the publisher's id and a URL. Nothing reads these files: a dataset is taken up by writing its declaration in `datasets/`, and its row is then removed.

| File | Datasets | Publishers |
|---|---|---|
| `catalogue/uk.csv` | 165, 56 of them NHS or health | ONS 64, NHS 48, GOV.UK statistics 45, the public health outcomes framework 5, UKHSA 3 |
| `catalogue/world.csv` | 103, each saying what its figures rest on and who first published them | World Bank 44, BIS 19, WHO 18, IMF 12, Eurostat 6, files 4 |
| `catalogue/text.csv` | 24 factual text feeds, with publisher, basis and licence | Legislation, Parliament's bills and votes, ONS bulletins, official statistics releases, safety alerts (MHRA, product safety, food, animal disease, chemical hazards), accident investigation reports (air, marine, rail), CMA cases, government algorithms, WHO outbreak reports, US federal rules, trial results, earthquakes, UN Security Council resolutions |

What was settled when the lists were made:
- **Left out on purpose:** speeches, press releases, news, policy papers, debates, executive orders and opinion-based rankings, because they are not factual records.
- **Left out because automated access was refused:** NHS prescribing (NHSBSA), NASA's temperature files and NOAA's monthly global CO2 concentration and annual growth rate files, as the `robots.txt` of `gml.noaa.gov` disallows `/webdata/`, where they are, to every agent.
- **A licence is needed first:** court judgments from Find Case Law need a free licence from The National Archives for bulk analysis.
- **Text licences:** 17 feeds are under the Open Government Licence v3 and 2 under the Open Parliament Licence; 2 are US government works, 1 is CC0, and 2 (WHO, ClinicalTrials.gov) have their own terms, to be read before each is taken up.
- **Country quality:** a world dataset may carry the World Bank's 0 to 100 statistical performance score per country. It rates the statistical system, not honesty; 70 and over as good and under 50 as weak are our own cut-offs.
- **Not checked live:** the lists came with scripts that were tested only against simulated responses, apart from two Our World in Data downloads. ONS file downloads, the DfE CSV route, the public health outcomes CSV route, the Eurostat bulk download and the layout of NHS edition pages were not seen working. NHS pages and ONS bulletins are read from web pages, so they are the likeliest to break, and the World Bank API timed out on several checks. Each source is checked as its step starts, as the original sources were on 2026-10-09.
- **Settled in step 16.5b,** for Eurostat's six: `estat.population_change` (`demo_gind`), `estat.ai_use_by_enterprises` (`isoc_eb_ai`), `estat.electricity_generation_monthly` (`nrg_cb_pem`), `estat.unemployment_monthly` (`une_rt_m`), `estat.gdp_main_components_quarterly` (`namq_10_gdp`) and `estat.hicp_monthly` (`prc_hicp_minr`), each fetched by `http_file` from the SDMX 2.1 dissemination API as SDMX-CSV 1.0, `application/vnd.sdmx.data+csv`, and built by the config-driven build by its header row; no new pattern was needed. A key holds a whole series, not a period: the API serves the latest revision of a dataset, or of a filter, whole at a fixed url, with no ETag, Last-Modified or Content-Length, to a HEAD or a GET, so a key per period through `startPeriod` and `endPeriod` would be probed to no purpose and fetched again every run, hundreds of keys a night against a daily budget of 20, and every row carries the dataset's `LAST UPDATE`, so each update would change every period's content however few values it revised. So the four Eurostat serves whole as text have the one static key `all`, which the validators already read as a whole series, and each run fetches it again and hashes it, as step 6.4 has it for a source that sends nothing to compare; two requests of the same url, whole and filtered, gave the same bytes, so a run that finds nothing new stores nothing new. The other two cannot be fetched whole: `namq_10_gdp` and `prc_hicp_minr` whole are served as gzip, 55 MB and 108 MB, under the CSV type with no Content-Encoding, which the build cannot read and `raw_field_count` refuses; and a filter is answered at once only below 500,000 cells, the codes it matches in each dimension, every period included, multiplied together, as Eurostat's guide to its asynchronous API says and HEAD requests bore out, while one up to 5 million is answered later, with an XML note of a queued request that the fetch refuses by its type. So each is keyed by unit, a static key of a filter below that: GDP's current prices in million euro, `CP_MEUR`, and the growth of chain-linked volumes on the quarter before and the year before, `CLV_PCH_PRE` and `CLV_PCH_SM`, of every component and country, seasonally and calendar adjusted, `SCA`, which 42 of its 44 geos have, all but Moldova and Kosovo, about 335,000 cells; and the HICP's annual rate, `RCH_A`, and its index of 2025 = 100, `I25`, of all items, the 13 ECOICOP 2 divisions, energy, food, alcohol and tobacco, non-energy industrial goods, services and all items but energy, food, alcohol and tobacco, about 325,000. Each has room for some 15 to 20 years of new periods. The units of volume levels and indices name a base year, so a new base is declared as a new key, as a DfE version is. By the observation counts the dataflows give and the bytes a row takes, a night fetches about 160 MB, `une_rt_m` about 59 MB of it, and nine keys of the budget's 20, whether anything changed or not; a probe that read each dataflow's `UPDATE_DATA`, a 5 KB answer, would spare that, and is left for the owners, as it is a probe of its own. Every file is UTF-8 with CRLF line endings, a header row and no quotes, and leaves a value it holds back empty, with an `OBS_FLAG` or a `CONF_STATUS` saying why, so it is read as null. `DATAFLOW` and `freq` hold one code each, mapped, so a file of another dataflow, version or frequency fails the build. The dimensions are kept as Eurostat's codes: their labels are its code lists, and it adds codes as it goes, such as `EA21` in 2026, which a map would fail on every time. `TIME_PERIOD` is text, as `2024`, `2024-Q1` and `2024-03`, the formats of this plan's keys, which a test holds every fixture period to by its frequency; a quarter has no strftime code to read as a date, so no period column is an `event_date` and no suite judges gaps, and `isoc_eb_ai` has no 2022 anyway, as the survey asked about AI only in some years. `LAST UPDATE` is text too: it is written as `27/10/26 23:00:00` in Luxembourg's time, where the dataflow says `2026-10-27T23:00:00+0100`, and with `+0200` in summer, so as a datetime it would be read as UTC and be an hour or two out. `OBS_FLAG` is kept as written, as its 42 codes are nine letters run together, and so is `CONF_STATUS`, of C, N and P. `OBS_VALUE` is a float hashed to 15 digits, every digit a double holds for certain, so each is kept as written. Each key mixes units, so its bounds are wide, set around the extremes the samples showed, to catch a file in another scale: for population change a minimum from -10 million to 0 and a maximum from 10 million to 1 billion; for AI use both from 0 to 100, a minimum below 50 and a maximum above it; for electricity a minimum from -100,000 to 0, as net generation dips below zero, and a maximum from 10,000 to 1 million; for unemployment a minimum from 0 to 100 and a maximum from 1,000 to 100,000; for GDP a minimum from -1 million to 0 and a maximum from 10 to 100 million; and for the HICP a minimum from -100 to 100 and a maximum from 10 to 10,000. Eurostat's data is under CC BY 4.0, cited by each dataset's DOI, but its data on countries outside the EU, EFTA and the candidate countries, such as the United Kingdom, the United States, Japan and Kosovo, which all but `isoc_eb_ai` hold, is for non-commercial use only, which each licence says. The fixtures are invented: geos `ZZ1` and `ZZ2`, as no one of the 4,292 geo codes Eurostat gives starts `ZZ`, and values made up to look like the source's, with its flags and a value held back. Each example has eleven or twelve variants: the five raw defects the others have, and for `une_rt_m`, the largest fetched whole, the dataset served gzipped; a new version of the dataflow, a column named another way and a value written `:`, as Eurostat's own tables write one it lacks, for the build; and a period given twice, a geo left empty and the bounds' scales for the built key. Not caught by any validator yet, and left for the owners: a row of another unit in a key of a unit, as a sale dated outside its key's year is not; a period not in its frequency's format; and a period missing from one series. Checked against the real source on 2026-12-24: `robots.txt` disallows only the old `/eurostat/SDMX/diss-web/rest/` API and gives no crawl delay; all six ids are dataflows the API serves, `prc_hicp_minr` the one made for ECOICOP 2 on 2026-01-27, whose classification is the dimension `coicop18`; an unknown dataset is answered 404 and an impossible filter 400, each as XML; and a range request is ignored. It was checked with HEAD requests, the dataflows, their structures and content constraints, filtered pulls of at most 5.5 MB and `demo_gind` whole, 4.3 MB and 64,775 rows, which builds with its declaration and passes every check, as filtered pulls of the other five do but for the bounds a pull without the EU's totals cannot reach.

**Settled in step 16.5c,** for BIS: six of its data sets, each an asset of its own as each has its own dimensions, are fetched by `http_zip` from the flat CSV files BIS publishes in bulk at `https://data.bis.org/static/bulk/<id>_csv_flat.zip`: `bis.central_bank_policy_rates` (WS_CBPOL), `bis.us_dollar_exchange_rates` (WS_XRU), `bis.long_consumer_prices` (WS_LONG_CPI), `bis.selected_residential_property_prices` (WS_SPP), `bis.debt_service_ratios` (WS_DSR) and `bis.credit_to_gdp_gaps` (WS_CREDIT_GAP): of the twelve BIS files looked at whole, those whose every row is an observation, the four of them the step named and the two smallest of the rest but WS_GLI, whose units and multipliers vary from series to series. A file is the whole data set as last revised, in place at a url that names no period or version, so each asset has one static key, `all`, which the suites already allow to hold a whole series; a revision is a change upstream, which the probe finds (step 6.4) and a run takes up as a refreshed key, with no promotion, as no logic changed. A range of keys would each read the same download, and config cannot cut one file into periods; a key per version, as the DfE's are, would select nothing, since the url serves only the latest. Each zip holds one member, `<id>_csv_flat.csv`, read by `member_prefix = "<id>_csv_flat"` and `member_suffix = ".csv"`. It is SDMX-CSV: the columns STRUCTURE, STRUCTURE_ID and ACTION, then the dimensions, TIME_PERIOD, OBS_VALUE and the attributes, each headed `ID:Label`, one row per observation, a coded field written as its code and its label, as `BR: Brazil`; UTF-8 with no byte order mark, LF line endings, a field quoted only where it holds a comma or a quote, which is doubled, and no empty field quoted, so `quotes_empty_fields` stays false. A column is named by its SDMX id in lower case, as `freq`, `ref_area`, `time_period` and `obs_value`, the names BIS uses in every data set and other SDMX publishers share, and read by its whole header, so a relabelled header fails the build. A coded field that says what a value means is mapped to its label in snake case: the frequency, unit, unit multiplier, collection, availability, observation status and confidentiality, a closed dimension such as nominal or real, the structure and action, and STRUCTURE_ID, which holds the data set's version, so a new version, which may code its fields another way, fails the build until it is read. A map lists what the file writes now, so a status or unit BIS starts to write fails the build, as DfT's codes do. An open list, the economies and currencies, which BIS adds to, stays as written, as do titles, notes and DECIMALS, which says how a value is shown, not what it means. TIME_PERIOD stays text, as `2024`, `2024-Q2`, `2024-05` or `2024-05-31`, since one column holds every frequency and no time format reads a quarter, so no date validator or suite applies. OBS_VALUE and OBS_PRE_BREAK are `f64`, with `NaN` read as null by `nulls`, since BIS writes it where the status says no value can exist, and `digits = 15`, since the files write at most 14 significant digits and a double holds any 15 exactly. The primary key is the dimensions, which SDMX-CSV writes before TIME_PERIOD, and the period. Each value has a `minimum`, `maximum` and `median` bound, outside the config hash, set from the real files to hold every value since each series began, with room, and to catch the values written a hundredfold either way; each declaration says why. The fixtures are invented in that form: economies and currencies coded `ZZA` to `ZZC`, a prefix no real one has (theirs are two and three letters), named and noted with `Fixture` in each, and invented values, with every code of every map, `NaN` where the real file has it, a quoted field with a comma and with doubled quotes, letters outside ASCII, values written with an `E`, a title with a space before it, which the build strips, as step 4.8 settles, and the earliest period each real file has. Each has nine variants, the same defects of each: an error page, an empty download and a member cut off mid row for the raw validators; a new version of the data set, a column relabelled and `NA` written for `NaN` for the build; an observation repeated, a period left empty and every value a hundredfold for the table. Checked against the real source on 2026-12-24, with HEAD requests and one download of each of the six: each answers 200 as `application/zip`, with a weak ETag, a Last-Modified and a Content-Length, and no content encoding when asked for one; `robots.txt` allows `/static/bulk/`; a data set that does not exist answers 404 as a page; the terms of use, at `https://data.bis.org/help/legal`, leave use unrestricted on conditions, the first that the BIS is cited as the source. The zips were 40 KB to 10.4 MB, their members 1.5 MB to 482 MB, from 7,248 rows (WS_DSR) to 1,497,396 (WS_XRU), and each was unique by its dimensions and period, built through its declaration and passed every check a run makes. stats.bis.org's structure API answered 503 that day, so the dimensions are read from the files. Not settled here, and left for the owners: the ETag and Last-Modified are those of whichever of BIS's servers answers, as six downloads of one file within a minute gave two of each for the same bytes, so a probe finds a file changed on about every other run, by what was seen, and fetches it again, to the same bytes, which publish nothing; that costs about 16 MB a time for the six. Of the other files looked at, WS_GLI and WS_CBTA hold observations alone, but WS_EER, WS_CPP, WS_DPP and WS_TC also write a row for each group of series with no frequency, period or value, holding attributes such as the unit that their observation rows leave empty, so taking them up needs a build that can read two kinds of row, or a decision on the group rows; they and the rest are for step 16.5g, where WS_XTD_DERIV and WS_OTC_DERIV2, of 1.5 MB and 3 MB, were not looked at inside, and the other five are 14 MB to 366 MB. No validator judges a period kept as text, so a period in the future or of another shape is not caught. The six declarations repeat the framing, status and unit columns, since a declaration has no way to share columns with another.

- **Settled in step 16.5d,** for the four `file` rows: Our World in Data's CO2 and greenhouse gas emissions dataset is `owid.co2_and_greenhouse_gas_emissions`, fetched by `http_file` as `text/csv` from the file OWID maintains, `https://catalog.ourworldindata.org/emissions/owid_co2/owid_co2.csv`, and built by the config-driven build by its header row; no new pattern was needed. The catalogue's url, on `raw.githubusercontent.com`, serves a copy frozen when OWID archived its GitHub repositories on 2026-12-15, before the release of 2026-12-18. The file is the whole series as last revised, in place at one url, so it has one static key, `all`, as BIS's files have (step 16.5c), and a release is a change upstream, which the probe finds by its ETag, Last-Modified or size, so a new release is taken up with no code change. The readme also gives a url for each release, `https://catalog.ourworldindata.org/garden/emissions/<date>/owid_co2/owid_co2.csv`, which keeps pointing at it; a key per release, as the DfE's versions are, was not taken, since each would hold the whole series again, would need a code change to be found, and could not be built by one declaration once a release renames a column. All 79 columns are declared, as the build refuses one that is not: `country` and `iso_code` as text; `year`, `population` and `gdp` as `i64`, as the file writes them as whole numbers, so one with a fraction fails the build; and the 74 measures as `f64` with `digits = 15`, every digit a double holds for certain, so each is kept as written, as the file writes at most nine. A declaration has no field for a unit, so the units of the codebook, `owid_co2.codebook.csv` beside the file, are said in one comment by the way the names end, with the exceptions where they come. The primary key is the country and the year: an aggregate, such as the world, a continent, an income group or a region as the Global Carbon Project draws it, marked `(GCP)`, is a row like a country's, with `iso_code` empty: the file writes no `OWID_` code, nor did the start and end of the frozen copy, read by range. A column OWID adds gives every row one field more, which `raw_field_count` refuses, so the download is quarantined and readers keep what they see; one it drops does the same; and one it renames, as `primary_energy_consumption` became `total_energy_supply` on 2026-11-10, keeps the count and fails the build, as the column declared is missing. So a release with other columns is noticed, and read once its columns are declared, never dropped or read as another; the variants `a_column_added_upstream` and `a_column_under_its_old_name` hold that. Bounds, outside the config hash, go on four columns, for the changes of scale a release could bring that no other check sees, each set from the real file with room: `population`, a minimum from 0 to 100,000 and a maximum from 1 billion to 20 billion, the world's being 8.2 billion, so a file in thousands is caught; `co2`, a minimum from 0 to 1, as fossil CO2 is never below zero, which OWID once had to fix (its changelog of 2021-09-16), and a maximum from 10,000 to 200,000 million tonnes, the world's being about 39,000, so a file in tonnes or in billions of tonnes is caught; `co2_per_unit_energy`, a median from 50 to 1,000, as it is in grams per kilowatt-hour since 2026-06-01, its median about 225, and was in kilograms before; and `share_global_co2`, a maximum from 99 to 101, the world's own share being 100, so shares written as fractions of one, or a file without the world, are caught. The other measures have none, as no change in OWID's changelog would be caught by a bound on one of them alone, and each would be another threshold to keep. The readme and the dataset page, `https://ourworldindata.org/datasets/emissions/owid-co2`, give no licence of the file's own: "Our World in Data collects and republishes this data; it is not the original producer. The licenses of the original sources still apply; each source above links to the producer's site, where its terms are stated. It is your responsibility to check that your use of the data is permitted by them, and to credit the sources correctly." They ask it to be cited as "Global Carbon Budget (2026) and other sources – with major processing by Our World in Data", and OWID's FAQ puts data "with major processing by Our World in Data" under CC BY 4.0. The codebook names the sources of each column: the Global Carbon Budget for 58, population from various sources, compiled by OWID, for 16, Jones et al.'s national contributions to climate change for 13, the Maddison Project Database for 5, and the Energy Institute's Statistical Review, Smil's Energy Transitions and the US EIA's international energy data together for the five energy columns, `total_energy_supply`, `energy_per_capita`, `energy_per_gdp`, `co2_per_unit_energy` and `co2_including_luc_per_unit_energy`. The declaration's licence and attribution say so, without the editions' years, which change with each release. OWID's energy dataset, `https://catalog.ourworldindata.org/energy/owid_energy/owid_energy.csv`, is not taken up, and its row stays: its codebook names the Energy Institute as a source of 117 of its 130 columns, and each page of `www.energyinst.org` asked for, its statistical review, terms and conditions and `robots.txt` among them, answered a non-browser client with 403 and a Cloudflare challenge, so the Energy Institute's terms could not be read. The Shift Data Portal, through which 12 columns come from Etemad and Luciani's World Energy Production 1800–1985 (Librairie Droz, 1991), released "with the agreement of B. Etemad", says in its legal notice, `https://www.theshiftdataportal.org/legal-notice`: "The Portal aggregates data that are publicly available. The Portal itself is under Creative Commons license (CC BY-SA 3.0)", and "You may use and/or distribute any of our data providing you use an acknowledgment, which includes the publication date, the source of the data, and our address", under a footer of "© 2023 The Shift Project. All rights reserved." The fixture is invented: entities named `Fixtureland`, `Fixture-on-Sea`, `Fixture St. Mary's`, `Fixture region`, `Fixture region (GCP)` and `Fixture world`, as no real one's name starts `Fixture`, the countries coded `ZZA` to `ZZC`, in the range ISO 3166 keeps for codes of users' own, the aggregates with none, and invented values in the source's shapes: fields empty outside the years each source covers, `0.0` and `100.0`, values below zero, and floats from 1e6 and below 1e-4 written with an exponent, with and without a point, which a test reads back as written. It has sixteen variants: the five raw defects the others have and a column added upstream for the raw validators; the column under its old name, a population with a fraction and an emission written `NA` for the build; and a country and year given twice, a country left empty, a CO2 emission below zero, every CO2 value in tonnes, the carbon intensity in kilograms per kilowatt-hour, every population in thousands and every share a fraction of one for the built key. Checked against the real source on 2026-12-25, with HEAD requests, ranges of the first 8 KB and one download of the CO2 file: it answers 200 as `text/csv; charset=utf-8`, where the frozen copy is `text/plain`, with an ETag, a Last-Modified and a Content-Length that four HEADs in a row gave alike, no content encoding when asked for none, and 206 to a range; `robots.txt` answers 404, so no rules apply; a file that does not exist answers 404. It was 21,364,581 bytes, 56,269 rows of 79 fields, ASCII, with no byte order mark, LF line endings, nothing quoted and nothing written where a value is missing; unique by country and year, of 259 entities, 223 with a code of three letters and 36 aggregates with none, from 1750 to 2025; the first five columns as above and the rest in alphabetical order, as the frozen copy's were, which had `primary_energy_consumption` where this has `total_energy_supply`. It built through this declaration and passed every check a run makes. NOAA's two files were found disallowed by `robots.txt` on 2026-12-24, and nothing was fetched from `gml.noaa.gov`. Not settled here, and left for the owners: the original sources' terms were not read, beyond the two above, so whether each allows the data to be stored and served again with attribution is not known from this step; the five energy columns rest on the Energy Institute as the energy file does, and the config-driven build cannot leave them out, as it refuses a column not declared. A download quarantined for a column added is not fetched again once the column is declared, as the probe finds the file unchanged since that fetch, so the key waits for OWID's next change to the file, or a way to fetch a key again at once. A release that wrote `NaN` where it now writes nothing would build, as polars reads `NaN` as a float, and pass, as bounds judge finite values only. No validator judges `iso_code` against ISO 3166, nor that the world's row is the sum of its countries'. The energy file's row in `catalogue/world.csv` still names the frozen copy's url.

## Terms

| Term | Meaning |
|---|---|
| Asset | Any node in the dependency graph: raw bytes from a source, a cleaned table, a derived table, a report |
| Dataset | One source and the cleaned table built from it, declared in one TOML file |
| Key | One independently built slice of an asset: a year of price paid data, a month of crime data, one boundary set |
| Object | One immutable stored version of one key |
| Content hash | A hash of an object's data. The identity of the data |
| Data id | A hash of everything that determines an object's content: code, config, environment, inputs |
| Snapshot | The manifest written by one run: which object every key points to |
| Ledger | The record of runs, data ids, content hashes, profiles and validation results |
| Profile | The distribution statistics of every column of one key |
| Space | A directory tree holding its own store: `prod`, `test`, `shared`, or a personal one |
| Hold | Refusing to publish a key; its last good version stays |
| Alias | Recording that a new data id produced data identical to an existing object |
| Promote | Publishing a key whose data really changed |
| Waiver | A committed entry releasing one held key whose anomaly is genuine |
| Example dataset | A tiny synthetic raw fixture in the repo that the real pipeline runs on in tests |
| Golden hash | The committed content hash an example dataset must build to |
| Console | The read-only web UI over everything the pipeline knows. Its home page is the status page |
| Heartbeat monitor | A service on another machine that expects a signal after every run and raises the alarm when one does not arrive |

## Design

### Assets and the DAG

**One contract for every asset.** Each is a typed declaration:

- name, licence and attribution
- its format: a table, raw bytes, a bundle of web responses, a model, an index
- how often it is collected or built
- the assets it reads
- the keys it expects
- its primary key and column kinds
- its validators, by name
- for a raw asset: `probe()`, which cheaply asks the source whether anything changed, and `fetch()`, which downloads the bytes
- for a table: `build()`, which turns raw or upstream data into a table

The runner, CLI, tests and docs all work from that declaration.

**Raw first, always.**

- Every dataset stores the exact bytes the source served before any parsing. No asset may read from the network except a raw asset's `fetch()`.
- Raw is append-only: a changed upstream file becomes a new object, and the old one is kept.
- None of the raw data exists today, so the first production run is a full fetch of every source.

**A DAG of derived data.**

- Assets form a directed acyclic graph: raw assets are usually the roots, and every other asset declares what it reads. A raw asset may itself read an upstream table to decide what to fetch (see Beyond tables).
- An asset can only read other assets through the store, never files by path, so the declared dependencies are the real ones.
- The graph is validated at load time: every dependency exists and there are no cycles.
- **Names** are a namespace and an asset joined by one dot: `land_registry.price_paid`. The namespace is the publisher (`land_registry`, `ons`, `news`) or the role (`derived`, `report`). A declaration's file is named after it: `datasets/land_registry.price_paid.toml`. A source's raw asset is `raw.` plus that name, the only three-part names, and `raw` is not free as a namespace.

```
raw.land_registry.price_paid ──> land_registry.price_paid ──┐
raw.ons.postcode_directory   ──> ons.postcode_directory ────┼──> derived.price_paid_by_lsoa ──> report.prices
raw.ons.boundaries           ──> ons.boundaries ────────────┘
```

**Expected keys are declared in config**, one of three ways:

- **Range:** a start, a step (year, quarter, month) and an end relative to today minus a publication lag. This replaces the old code's hand-written `get_years()` and `get_months()` functions and its hard-coded six-month lag in the crime data.
- **Discovered:** `probe()` lists what the source currently offers.
- **Static list:** for example the ONS boundary sets.

A downstream asset takes its keys from upstream through a declared mapping:

| Mapping | Meaning | Example |
|---|---|---|
| `same` | One key from one upstream key | A cleaned month from a raw month |
| `rollup` | One key from several upstream keys | A year from twelve months |
| `all` | One key from every upstream key | A national summary |
| `latest` | Every key reads the newest upstream key | Each month of prices joined to the newest postcode directory |

`latest` has a cost worth knowing: a new postcode directory release makes every key of every asset that joins to it stale.

Settled in step 2.10, in `fryer.core.period` and `fryer.core.keys`:

- **Key formats.** `2024`, `2024-Q3`, `2024-05` and `2024-05-31`. Each starts with its year, so within a step the keys sort in time order. An asset built from `all` reads has the one key `all`.
- **The current period is a key,** as Land Registry publishes the year so far. `lag_steps` moves the newest key back that many steps. Periods turn at midnight UTC.
- **`rollup` rolls up to years,** from quarters, months or days. Several reads give the keys that all of them have; `latest` adds the newest key of an input to every key.
- **Each expected key records the input keys it reads,** for the data id and the planner.

**What a declaration looks like.** Illustrative only; the field names are settled in phase 2.

```toml
# datasets/land_registry.price_paid.toml
name    = "land_registry.price_paid"
licence = "OGL-3.0; extra conditions on address fields"
verify  = "full"

[source]
fetch = "http_file"
url   = "http://prod.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com/pp-{key}.csv"

[keys]
kind  = "range"
step  = "year"
start = "1995"

[table]
primary_key = ["id_transaction"]
suites      = ["yearly_series"]

[table.columns.price]
kind   = "money_gbp"
bounds = { median = [20_000, 2_000_000] }

[table.columns.postcode]
kind = "postcode"

[table.columns.property_type]
map = { D = "detached", S = "semi_detached", T = "terraced", F = "flat", O = "other" }
```

```toml
# datasets/derived.price_paid_by_lsoa.toml
name  = "derived.price_paid_by_lsoa"
build = "fryer.derive.price_paid:by_lsoa"

[reads]
"land_registry.price_paid" = "same"
"ons.postcode_directory"   = "latest"
```

```python
# src/fryer/derive/price_paid.py
def by_lsoa(price_paid: pl.LazyFrame, postcodes: pl.LazyFrame) -> pl.LazyFrame:
    return (
        price_paid.join(postcodes.select("postcode", "lsoa_code"), on="postcode", how="left")
        .group_by("lsoa_code", "month")
        .agg(median_price=pl.col("price").median(), sales=pl.len())
    )
```

### Beyond tables: feeds, text, models and files

The foundation carries over unchanged to any kind of data: raw first, content addressing, data ids, the DAG, promotion, validation before publishing, the console and the permissions. But the sections above were written around tables built from files once a day. Five of those assumptions are loosened so that news, text and other data fit.

| Assumption so far | What breaks it | The extension |
|---|---|---|
| A raw asset is a root of the graph | Article pages are fetched from URLs found in a feed; so is any lookup or enrichment | **Dependent fetches.** A raw asset may read an upstream table to decide what to fetch. Only a raw asset touches the network, as before |
| One raw file per key, checked once a day | A news feed shows its last few dozen items and forgets the rest within hours (the BBC feed asks to be polled every 15 minutes) | **Collected keys.** A key such as one day holds many fetches. It is open while its window lasts and is rebuilt on each run; when the window closes it is final. Each source has its own collection interval |
| Every asset is a Parquet table | Web pages, PDFs, images, model weights, search indexes | **Formats.** An asset declares its format. Web responses are bundled into one archive file per key (the WARC format) instead of millions of small files |
| A build depends only on code, config, packages and input data | Sentiment, entities, topics and embeddings come from a model | **Models are assets.** Model weights are fetched once, stored by hash like any raw file, and read as an input, so the model is part of the data id automatically |
| Everything can be rebuilt to the same bytes | A hosted model or any outside service answers differently each time, and is withdrawn eventually | **Record, do not recompute.** A call to an outside service is a dependent fetch: the request and its answer are stored as raw. Rebuilding replays the stored answer and never calls again |

**What else text needs:**

- **Validators for text,** as column kinds like the rest: `headline`, `body_text`, `url`, `language`, `published_at`. They check emptiness, valid encoding, length, leftover markup, duplicate rate, language share, and that a published date is near its fetch date. Volume per source per window is compared with its baseline like any other statistic.
- **Uniqueness across keys.** An article seen on two days must land in one key, decided by its first-seen time, and a validator checks that no item appears in two.
- **Comparing floats with a tolerance.** Embeddings differ in their last digits between machines. They are hashed at a declared precision, as every float is.
- **Search.** Full-text and similarity indexes are built as assets with DuckDB's extensions. An index is a disposable cache: it is rebuilt when its input changes and is not compared byte for byte.
- **Manual files.** A file someone downloads by hand is dropped into an inbox and collected as raw like any other. This also covers the school performance years the API lacks.

**What is not a technical question:**

- **Permission to collect.** The school performance site showed the pattern: a source may forbid automated access. Every source declares its terms, the fetcher honours `robots.txt` by default, and overriding that is an explicit, reviewed line of config.
- **Copyright.** A feed's headlines and summaries are offered for reuse on stated terms; full article text usually is not. Storing text for private analysis and showing it in the console are different things, so each asset declares whether its text may be displayed.
- **Having to delete.** Raw is kept for ever, but a licence or a legal request can require removal. A purge is a deliberate admin action that records what was removed and marks everything built from it as no longer reproducible.

**Local models now, hosted models possible later.** Only local models are used for now. Four rules, followed from the start, mean a hosted model can be added later as a change of config and not of design:

- **Applying a model is always its own asset.** No build calls a model in passing. An asset such as `news.article_embeddings` takes a table in and puts the model's output out, and everything downstream reads that asset. With a local model it is an ordinary build. With a hosted one it becomes a recorded fetch. Nothing downstream can tell the difference.
- **Requests have an identity.** A recorded call is stored under the hash of the model name, the prompt, the settings and the input, so the same request is never sent twice and a rebuild finds its answer.
- **The run budget has a line for spend,** beside keys, duration and bytes. It is zero for now.
- **Each source lists the hosts it may contact,** and the pipeline can reach nothing else. A hosted model would be one more declared host, with its key in the vault.

**Everything open now, private data possible later.** All data is readable by everyone on the machine for now. Private data, when wanted, is controlled by ordinary file permissions, and these rules make room for it from the start:

- **Every asset has an access class.** The only class for now is `open`. A class is a Unix group.
- **Each class is its own tree in the store,** with its own raw, objects, manifests and ledger export, owned by that class's group. Adding a class later is a new directory and a new group, not a migration. Profiles and validation results live with the class too, because a column's minimum and maximum are data.
- **Privacy flows downstream.** An asset is at least as private as the most private thing it reads. Making something more open than its inputs (an aggregate, say) takes an explicit line of config that the other owner reviews. This is checked when the graph is loaded.
- **The shared console shows only `open` data.** Someone entitled to private data sees it by running `fryer ui` as themselves, so the operating system decides what they can read, not application code.
- **Private data never leaves the machine.** No fetch that contacts an outside host may read a non-open asset, and alerts carry no values from one. Both are checked when the graph is loaded.

**Built in steps.** The contracts in phase 2 already carry the fields these extensions need (format, collection interval, reads on a raw asset, many fetches per key, access class, spend), because adding them later would break every track. Feeds, text and local models are built in phase 15, with a pilot source that exercises all of it: a set of news feeds, the article pages they link to where the terms allow, and a local embedding model. Hosted models and private classes are built only when wanted; each is then a small piece of work on top.

### Identity and versioning

**Three identifiers, three jobs:**

| Identifier | Question it answers | Used for |
|---|---|---|
| Data id | Could the output differ? | Deciding what needs checking after a code, config, environment or input change |
| Content hash | Did the output actually differ? | The identity of the data: what readers see and what downstream assets depend on |
| Git SHA and image digest | How do I recreate it? | Provenance: checking out and re-running the exact code that built a version |

The alternative considered was pinning data to a git SHA alone. It is simple and exact, but every commit, including a README edit, becomes a new data version. Deciding that data built at one commit is still valid at the next is then the same equivalence problem, solved by hand. So the git SHA is kept as the route to reproduce a version, and the data id as the automatic change detector.

**The data id** of a built key is the SHA-256 of four parts:

| Part | What it covers | How it is computed |
|---|---|---|
| Code hash | The asset's build code and every first-party `fryer` module it reaches, transitively | Parse with `ast`, drop docstrings, hash `ast.dump()` without line or column attributes. Comments and formatting do not change it; any change to logic does. |
| Config hash | The parts of the declaration that affect content: source, keys, columns, mappings | Hash of the validated config serialised canonically (sorted keys). Validator thresholds and waivers are left out, so tuning a threshold does not send every key back through promotion. |
| Environment hash | Runtime package versions and the Python version | Hash of `uv export --frozen --no-dev --hashes` plus the interpreter version. Dev and test tools are excluded, so a ruff upgrade changes nothing. |
| Input content hashes | Every upstream key this one reads | The content hash of each input, not its id. An input that was rebuilt to identical data therefore does not change anything downstream. |

- **Code reached through config counts.** A fetch pattern or cleaning utility named in TOML is included exactly as if it were imported.
- **A shared helper counts.** A change in a common module changes the id of every asset that uses it, and of no others.
- **The runner and store do not count.** Builds are pure and never import them, so changes there change no data id.
- **A runtime dependency upgrade changes every id.** What happens next is decided by promotion, not by an automatic republish.
- **What the code hash follows,** settled in step 2.11 in `fryer.core.code_hash`: whole modules, read as source and never imported, and every other file in a reached package, such as a mapping kept beside a build. Module and function docstrings are dropped; a class's is kept, because pydantic writes it into a schema. From the build named in config, every `fryer` module imported anywhere in a reached file, by any form of import, including imports made only for type checking, and every package above each. Other packages are left to the environment hash. Refused, because no reading of the source can follow them: `importlib`, `pkgutil`, `runpy`, `builtins` and `inspect`; `__import__`, `exec`, `eval`, `compile` and `sys.modules`; what a module knows of its own loading and code (`__doc__`, `__file__`, `__path__`, `__builtins__`, `__loader__`, `__spec__`, `__code__`, `__dict__`); a star import from `fryer`; a module beside a package of the same name, or beside a compiled extension. These guard against mistakes, not against deliberate evasion, which review, `fryer verify` and the build-twice check are for. A module reached as an attribute, such as `fryer.clean.text.tidy` after `import fryer.clean`, is followed.
- **The other parts,** settled in step 2.12 in `fryer.core.data_id`. The config hash is the validated declaration as canonical JSON, without its description, licence, attribution, display flag, proof level, validators and suites; its columns stay in declared order, because a file without a header row is read by position. The environment hash is `uv export --frozen --no-dev --hashes --no-header` with the interpreter's name, version and build, and the platform's system and machine, since one lock installs different wheels on each. The inputs hash is each input asset and key with its content hash, sorted. The data id hashes the four together. The shared ids (`ContentHash`, `DataId`, `RunId`) moved to `fryer.core.ids`, so core does not depend on the store.
- **The id deliberately over-approximates.** It answers "could the output differ?" and errs towards yes. A hash that misses a real change would silently leave wrong data in place, which is the one failure this design must not have.
- **What it cannot see** is forbidden instead: a build may not import dynamically, read files, read environment variables or read the clock.
- **Raw is identified by content alone.** The id of a raw object is the SHA-256 of its bytes, since identical bytes are the same data whatever code fetched them. The hash of the fetch code is recorded in the ledger as provenance.

**The content hash** is computed over the rows of a key in a canonical order, not over Parquet bytes.

- Every table declares a primary key, which gives the order.
- It must be streamable and stable between library versions, which rules out polars' `hash_rows`.
- Floating-point sums computed in parallel can differ in their last bits from one run to the next. Money is therefore stored as integers, and every float column declares `digits`, the significant digits it is hashed to (step 3.1).
- The method was settled in step 3.1, in `fryer.store.content_hash`, by measuring two candidates on the full price paid data (31,791,593 rows) under DuckDB 1.4.5 and 1.5.6. **Each row is written as text and hashed with SHA-256, and the row hashes are added up in four 64-bit lanes**; the content hash is the SHA-256 of the column names, kinds and digits written as JSON, the row count and the four sums. It guards against accidental change, not against rows made to collide. It took 10.5 s and 0.6 GB. The alternative, sorting by primary key and streaming the rows through one SHA-256 in blocks, took 17 s and 24 GB. Both gave the same hash on both DuckDB versions, on every run, for shuffled rows, and changed when one price changed.
- **How values are written:** each column cast to text by DuckDB, in a session fixed to UTC; text with backslash, tab, newline and carriage return escaped; a float rounded to its declared significant digits, with every NaN and both zeros written one way; a null as `\N`, which no escaped value can be; columns joined by tabs. Kinds are read from the Parquet schema polars wrote, since DuckDB converts some types on reading: only text (with Enum and Categorical), 64-bit integers, floats, booleans, dates and microsecond datetimes are hashed. Anything else is refused, as are names differing only by case, a table without columns and a path DuckDB would read as a pattern. A committed golden hash of a table holding every type and the hard values (nulls, separators, non-ASCII, -0.0, NaN, infinity, the extremes of a double, a time in another zone) fails CI if a DuckDB upgrade writes any value differently.

**How reproducibility is ensured:**

- **Inputs are pinned.** A run records the exact raw hashes it read, and raw objects are immutable.
- **Code is pinned.** A run records the git SHA and refuses a dirty tree in production.
- **Environment is pinned.** `uv.lock` with `uv sync --frozen`, a fixed Python version, a fixed timezone (UTC) and a Docker image whose digest is recorded for every run.
- **Builds are deterministic.** No clock, network or randomness inside `build()`. The `datetime_download` column that the old code added to every row is recorded in the ledger instead, because it makes otherwise identical outputs differ.
- **It is tested, not assumed.** `fryer verify <run>` rebuilds a run's outputs from its recorded raw hashes and compares content hashes. CI builds the example datasets twice and requires identical results. Settled in step 3.7, at the store level: the same synthetic table, of more than one row group, is built in two fresh processes, from rows in different orders, under different polars thread counts, hash seeds and time zones, into separate stores and into one. It gives one content hash, the same object bytes, and one object in a shared store. Later phases run the check on real builds.

Limits worth knowing:

- Reproducibility starts from the raw data held. What a source served before the first fetch cannot be recovered.
- The environment hash covers Python packages, not system libraries inside the image (GDAL, for example). The image digest in the ledger covers those, and `fryer verify` is what catches one changing an output.

### The store

Data is stored as content-addressed files.

```
prod/
  open/                             one tree per access class; "open" is the only one for now
    raw/<sha256>                    immutable source bytes
    tmp/                            writes in progress; what a crash leaves is swept by the next writer
    objects/<content-hash>/         immutable built data: one or more files
    manifests/<run-id>.json         asset and key -> content hash, for one run
    current -> manifests/<run-id>.json  swapped atomically when a run publishes
    ledger-export/<run-id>/         read-only Parquet tables for the console and users, one export per run
    ledger-export/current -> <run-id>  swapped atomically when a run exports
  ledger/ledger.sqlite              the database, private to the service account
```

- **A raw file** is streamed into `tmp/`, hashed on the way, written to disk, and only then linked to its name in `raw/` (step 3.2). A link never replaces a file, so the same bytes stored twice are one object, and a write that fails or is killed leaves nothing half-written in `raw/`: a name there only ever points at bytes already whole on disk. A failed write removes its own temporary file; one killed outright leaves it in `tmp/`, which only the run holding the single-writer lock clears, since any other write may be in progress.
- **An object** is one version of one key, named by its content hash and never modified. It is written to a folder in `tmp/`, synced to disk, hashed by reading the file back, and only then moved into place, so its name is the hash of what was written, not of what was meant to be (step 3.3). Identical content is the same object, so rebuilding to identical data writes nothing new. Rows are sorted by the primary key, then by every other column, and written in row groups of a fixed size, so the same rows in any order are written as the same bytes and a reader of a few keys reads only the row groups that hold them.
- **A snapshot** is the manifest written by one run. Publishing means writing the manifest and swapping `current` in one atomic step, so a reader sees all of the old state or all of the new, never a mixture. Settled in step 3.4: a manifest lists every published key of every asset, not only the run's own, so reading as of a run reads one file. It is written to `tmp/`, synced, made read-only and linked to its name, which never replaces a file, so a run publishes once. Then a relative link made in `tmp/` is renamed over `current`, which replaces it in one step. A publish that fails before the swap removes its manifest, so it publishes nothing, even as of its own run, and the run can try again. One killed outright between the two leaves a manifest that `current` never named, and readers of `current` stay on the old snapshot.
- **An object is invisible until a snapshot points to it.** There is no separate staging area: a built but unpublished object is simply not yet referenced.
- **Time travel** is reading through an earlier manifest.
- **Readers never use paths.** `read(asset="asset")`, from `fryer.read`, returns a polars LazyFrame, and DuckDB views are generated from the current manifest for SQL and dashboards.
- **Read-only access is plain file permissions.** Readers only open immutable files. The ledger database (SQLite) is private to the service account; each run exports its tables as read-only Parquet for the status page and for users, so no database is shared between a writer and readers. The ledger keeps what the console needs to explain a version: the four parts of each data id separately, the input hashes of every key, and the timing and size of every step of every run. Settled in step 3.5: the database has a table for each table of the export, with the same columns, made from the same row classes, as SQLite STRICT tables that refuse a wrong type or a null where none may be. A value outside a fixed list is refused when its row is made and again at export, not by the database, so a list that grows, as the validators do, leaves an older ledger writable. A ledger whose tables, indexes, views or triggers differ from what the code defines is refused, not written into. Times are kept as whole microseconds. Rows are only added, but for a run's end and a version's move from pending to published, settled in step 4.4 (see A run, step by step); how a version's status changes otherwise comes with the steps that need it. The folder is the service account's alone, and the ledger refuses one that others can open. An export is written whole under `tmp/`, synced, made read-only and moved to `ledger-export/<run-id>/`, then `current` is swapped to it as a snapshot's is. A reader resolves `current` once, so all its tables come from one export. Every export is kept for now. There is one database for every access class; which rows each class's export holds is settled when a second class is added.
- **Geometry** is stored as GeoParquet.
- Settled in step 8.5: geometry is built with no new dependency or extension. A column of dtype `geometry` holds a shape as WKB, in longitude and latitude on WGS 84, and is the only binary a table holds. The `arcgis_paged` build reads each GeoJSON shape and writes its WKB in Python, in `fryer.clean.wkb`, keeping each coordinate exactly as JSON gave it; it takes Point, LineString, Polygon and their Multi forms, and refuses a ring that does not close, a position that is not a longitude and a latitude, and a collection of mixed shapes. The object store writes a binary column with GeoParquet 1.1 metadata, `encoding` WKB and no `crs`, which GeoParquet reads as OGC:CRS84, so DuckDB 1.5 with no extension reads it as `GEOMETRY('OGC:CRS84')`. The content hash takes a binary column only where the file's GeoParquet metadata names it a shape and holds what fryer writes, and hashes its bytes as hex with DuckDB's GeoParquet reading turned off, so the hash does not hang on how DuckDB reads geometry. A shape's profile is its count, nulls and the smallest and largest WKB in bytes. Not built yet: the geometry validators (valid shapes, inside expected bounds), which need geometry functions DuckDB has only in its spatial extension, and any coordinate system but WGS 84. Decided on review: those validators will use shapely, added then as a pinned dependency, since its wheels carry GEOS and nothing is downloaded at run time, as DuckDB's extension would be.

**What a snapshot guarantees:**

- Every key in it passed validation.
- All keys of one asset were built by the same code, config and environment, or were proven identical to keys that were. An asset never appears half old logic, half new.
- It is not guaranteed to be fully fresh. If an asset is held, it stays on its last good version while its inputs move on. A manifest holds only pointers (step 3.4); the ledger's versions and inputs tables record what each version was built from, and the status page lists any asset that is behind its inputs.

**Retention:**

- Raw is kept for ever by default. It is the one thing that cannot be recreated.
- Manifests are kept for a minimum period, so a long-running query never loses its files.
- Built objects that no retained manifest points to are removed by policy, not by hand.

**Keeping a move to DuckLake possible:**

- Everything reads and writes through one small `Store` interface: keep raw bytes and read them back, keep a table, publish a set of pointers, resolve an asset as of a run, scan an asset. Nothing else knows the layout on disk: raw is read back as a stream, never a path.
- One store holds one access class of one space, matching the layout above, so no method names either.
- Objects are stored by content alone and tied to a key only when published. A key holds one object; many fetches into one key, as a feed has, are bundled into one object, as web pages already are.
- Data ids, content hashes, the ledger, promotion and validation sit above the store and do not depend on it. A different store changes where the bytes live and how they are read, not how versions are identified.
- The interface has its own contract tests. A DuckLake implementation would have to pass the same tests. Settled in step 3.7: the store on disk, `DiskStore` in `fryer.store.disk`, is the raw store, the object store and the manifests of a location's `open` tree, the tree `fryer.read` looks up. The contract tests run against it and against the in-memory store; none had to change. Two were added for what the stores did differently: a run that has already published is refused before its pointers are checked, and scanning keys of different schemas is refused with an error naming the asset and the keys, the same check `fryer.read` makes, from one shared function. Like the in-memory store, it refuses before writing anything a publish that points at bytes it holds in neither `raw/` nor `objects/`, and refuses to scan an asset with a raw key. An object missing since it was published is reported missing, not taken for raw.
- Only one implementation is built now, with no plugin system.

Reasons that would justify the move later: needing row-level updates instead of whole-key rewrites, analysts wanting SQL time-travel syntax, or many small files needing compaction.

### A run, step by step

Every run, scheduled or manual, does the same things in the same order:

1. **Preflight.** `fryer doctor` checks the machine. The run takes the single-writer lock and records the git SHA and image digest. In production a dirty tree is refused.
2. **Probe.** Each source is asked cheaply what it offers and whether anything changed.
3. **Plan.** Expected keys are compared with what the store holds; each key gets a state (below). The plan is ordered and cut to the run's budget.
4. **Work through the plan,** one key at a time:
   - a raw key is streamed to disk, hashed, validated and stored
   - a table key is built from its inputs, hashed, profiled, validated and stored
   - the result is recorded in the ledger at once: built, held or failed
5. **Decide what to publish.** For keys whose data id changed, promotion decides between alias, promote and hold.
6. **Publish.** One new manifest; `current` is swapped.
7. **Report.** The ledger is exported, one summary is sent, the heartbeat monitor is signalled, the lock is released.

**Commit and publish are different moments.** Each key is saved as soon as it is built, so an interrupted run loses at most the key in flight and the next run picks up where it stopped. Readers see nothing until the run publishes.

**The planner puts each expected key in one state:**

| State | Meaning | Action |
|---|---|---|
| Missing | Expected, never built | Build |
| Stale | Held in the store, but its data id no longer matches (code, config, environment or an input changed) | Rebuild, then promotion decides |
| Failed | The last attempt errored or was held by validation | Retry with backoff; alert after a set number of attempts |
| Unavailable | The source does not offer it yet | Probe again next run; alert only once past the freshness limit |
| Current | Data id matches | Skip |

**The scheduled run and a backfill are the same planner.** A new dataset is "every key missing". A code change is "many keys stale". A gap from a week of failed runs is "seven keys missing". None of these needs special handling or anyone working out a date range by hand.

Settled in step 6.1, in `fryer.run.planner`: `plan()` is a pure function of the time, the expected keys, each table asset's code, config and environment hashes (worked out before, as they read files and run uv), what the current snapshot points at, the ledger's versions and steps, and the raw keys the source said it does not offer. It reads no clock, file or store. A raw key is current once the snapshot holds it, even if the source has since withdrawn it; then unavailable if the source does not offer it; then failed if its last attempt failed; else missing. Raw is never stale: a change upstream is found by probing (step 6.4). A table key's data id is made from the content the snapshot holds for each input, and only once every input is settled: current, and holding after this run what readers see now. A key reading an input that this run builds first (missing, stale, failed, or pending and waiting to be published) cannot be current, so one run carries a change all the way down the graph and the next does nothing; the runner checks the data id again once the input is built and skips the key if it came out the same. With every input settled, a key is current when a version under that data id holds the content readers see, whatever its status; or when one is pending, waiting for the rest of its asset, which leaves what reads it unsettled until it is published; or when one was rejected by a rollback, so building it again would only give what was withdrawn, and it waits for a fix while readers keep what they see. Otherwise it is unavailable if any input is, which carries down the graph, then failed if its last attempt failed, then missing if the snapshot holds nothing for it, else stale. `expected` must list every input before what reads it, or the plan is refused. A key's last attempt is its steps in the last run, by time, that tried it, skipped steps not counting, and it failed if any of them failed or was held, so a later run that got through clears a failure. A stale key's reason names the first input it waits for (`reads example.sales 2024, which is stale and built first`), or else the parts that differ from every recorded version of what readers see (`code, config changed`), or says only that the data id changed; its estimated size is that version's, and every other estimate is left for step 6.2. Keys come out in the expected order, upstream first; ordering and budgets are step 6.2.

Settled in step 6.2, in `fryer.run.order`, `fryer.run.estimates` and `fryer.run.budget`: `plan()` keeps its arguments and orders and estimates the keys; `budgeted()`, as pure, then cuts that plan to a `Budget` of keys, bytes, duration and spend in pounds, every line required, none negative and none endless, so a backfill passes a larger one. It returns a `Plan`: the `PlanOutput` that `fryer plan` prints, and the keys taken, in the order the run works them. Assets keep the expected order, so every input comes before what reads it, and within an asset keys go stale, then missing, then failed, then unavailable, then current, each newest first; newest is last in text order, which holds for every range step and for discovered or static keys only where they sort by date. Only stale, missing and failed keys can be worked, so only they are estimated and only they can be cut; since step 6.3 a run works no stale key and not every failed one, and the keys it leaves alone are neither estimated nor cut, as step 4.5 settles. A key is estimated to take what it took before: a table key the size of the version readers see, else of its last recorded version; a raw key what its last successful fetch wrote; and the duration and spend of its last attempt, every step of the last run that tried it, a step left open telling no duration. A key with none of these on record takes the nearest key of its asset that has it, the newer on a tie, else has no estimate, which counts as nothing against the bytes, duration and spend, so a new asset is held back by the key line alone. The cut chooses each asset's newest worked key before any asset's next, by a key's place among its asset's worked keys, so a raw backfill larger than a run still leaves room for the newest table keys, and recent data is usable while history fills in; the keys taken are then worked in the plan's order. A key is taken only with every key it waits for, at any depth, and only if all of them fit in what is left of every line; a key that does not is passed over, not the end of the run, so one large key does not hold back the smaller ones after it, and a key larger than a whole line waits for a larger budget, as `fryer backfill` gives. A key waits for each worked key it reads; and since an asset moves as a whole, a key reading a worked or pending key of an asset being rebuilt (one with a stale key or a pending version) waits for every worked key of that asset, as built before the asset moves it would only be built again next run. A key waiting for one that is left out is left too. A key left out keeps its state and its estimate, and its reason says why, so the 2.7 output is unchanged: `not built yet; left for a later run, past the run's byte budget`, naming the first line passed in the order keys, byte, time, spend, with ` with what it waits for` when the keys it brings along pass it; `...; left for a later run, as it reads raw.example.sales 2024, which is left too`; or, for a key of an asset being rebuilt that it does not read, `as it waits for example.sales 2024, which is left too`.

Settled in step 4.4, in `fryer.run.runner`: `run()` is the minimal runner, plan, fetch, build and publish, given the settings, the graph, a Clock, the run's one `HttpClient` and a `Code`: the folder holding the `fryer` source, read for the code hashes, the environment hash, the git SHA, whether the tree is dirty, and the image digest, all worked out once by the caller (step 4.5). A run needs a write location, and in production refuses uncommitted code. It takes the single-writer lock, `fryer.run.lock`: an exclusive, non-blocking `flock` on `.fryer-lock` at the root of the write location, held for the whole run and freed by the kernel when the process ends, however it ends; a second writer is refused at once with a message naming the location, not made to wait, and readers never touch the lock. Holding it, the run sweeps `tmp/`, and does its own downloads and copies in a folder there, on the store's file system. A run id is the start time from the Clock, `20261011T020000Z`, and two random bytes in hex. Expected keys are listed and every table's code, config and environment hashes worked out before anything is recorded, so a graph the runner cannot run is refused with nothing written: only `http_file` is fetched, and a declaration that names a build is refused until builds in Python come. A dataset that names no build is built by `fryer.clean.configured:build_configured`, its raw read by `scan_headerless_csv` and cleaned by `clean_table`, and its code hash is reached from that one module, so a change to the reader or to any cleaning it uses changes the data id, and a change to the runner, the store or the fetch code does not; a raw asset's fetch code hash is reached from `fryer.fetch.http_file`. The planner of step 6.1 is used whole, with the snapshot, and the versions and steps read back from the ledger, which, unlike the export, holds what an interrupted run did; nothing is probed, so every key counts as offered. Only missing keys are worked on, in the plan's order, and current ones skipped; stale, failed and unavailable keys are left untouched, without a result, for promotion (phase 7), retries (step 6.3) and probing (step 6.4); since step 6.3 failed keys past their backoff are worked on too, and since step 4.5 only those the run's budget takes. A raw key is fetched, stored by its bytes and its download removed; a table key is built from the bytes as stored, copied out to a file for the reader, never from the download, so a build can be repeated from the store alone. A key reading one that failed or was skipped in this run is skipped; one reading a key left untouched is left too. A fetch fails on a `FetchError`, a build on a cleaning, polars or store error; either records the key as failed and the run goes on; anything else is a fault, and ends the run. What is saved when: the run's row first, as interrupted with no end; the plan's step once planned; each fetch's row and step as it finishes; each build's version, as pending, its inputs and its step, together, as it finishes; then, when anything was fetched or built, one publish of every key this run made, and after the swap, in one transaction, every entry of the new snapshot, read back from its manifest (all published keys, not only the run's or the graph's), the publish step, and every pending version that snapshot holds marked published; a run with nothing new publishes nothing. Last, the run's row is given its end and outcome, failed if any key failed, else succeeded (held, and of what stands, since steps 5.7 and 6.3), and the ledger is exported, every run, as `ledger-export/<run>`. A run's end and a version's move from pending to published are the ledger's two updates, `Ledger.end_run`, which changes only a row still without an end, and `Ledger.record_published`, which changes only a row still pending and refuses the whole publish otherwise, so the export keeps one row per run and one per version; every other row is only added. So a run killed part way stays interrupted and loses at most the key in flight: the next run takes up, without fetching or building, a missing raw key's newest fetch made by the same fetch code, and a missing table key's newest pending version under the data id it has now, where the store still holds their bytes; anything else is fetched or built again. A run killed after the swap but before the ledger recorded it has published what the ledger does not know of: the next run, holding the lock, finds each interrupted run whose manifest is there but whose snapshot entries are not, and records them, and marks published the pending versions it holds, under that run, without a publish step, whose times are lost; that run's own row stays interrupted. `DiskStore` gains `size`, the bytes kept for raw or an object, `holds`, `snapshot`, every key of every asset as of a run or now, `published`, and `sweep`; the ledger gains `read`, of one table's rows.

Settled in step 6.3, in `fryer.run.retries`, `fryer.run.outcome` and `fryer.core.backoff`: a run works missing keys and, after them within each asset as step 6.2 orders them, failed keys whose backoff has passed; stale keys still wait for promotion (phase 7), and so does a failed key readers already see something under, since building it again changes what they see. A key's attempts are its steps run by run, skipped steps not counting, and its streak is how many of its attempts in a row, up to its last, failed or were held, so one that got through ends it and a run that skipped it neither ends nor lengthens it. A failed key is tried again from the start of the step its last attempt failed or was held at, plus a wait that starts at an hour and doubles with each attempt of the streak, up to a week: runs are nightly, so the first few failures are retried by the next run, then every few nights, then weekly, and a key is never given up on. The numbers are `RETRIES`, a `Retries`, which, like the fetch `Policy`, is a `Backoff`: one first and longest wait, the longest at least the first, and a wait doubled one failure at a time, so a key failing for years waits a week rather than past what a time can hold. Until then the key is left alone, with no result, and so is what reads it. The backoff is of the key, not of its data id: a fix to its code or config waits out the wait it has, as the ledger records no data id for a failed build to tell the fix by; a way to try a key again at once is for the CLI. Tried again, a failed fetch fetches again and a failed or held build builds again; content held before is built and judged again, and its profile, kept once, is not added again. A key is alerted on at each attempt it fails from the third in a row: `alerted()` gives the keys a run tried whose streak reached `alert_after`, and `fryer.run.alert.failure_alert` what a person reads of one, for the run's summary (step 11.3): how many attempts in a row, the run and step of the last and its error or that it was held, the first time it is tried again, and that what reads it is not built until it gets through. Failures are contained by what reads what: `blocked()` skips a key reading one that failed, was held or was skipped this run, so a failure skips its descendants at any depth and nothing else, and every other key is built and published. A run's outcome is of what stands once it is done, as the honest exit goal asks: `failed` if any key the graph expects last stopped at a failed step, else `held` if any last stopped at a held one, else `succeeded`, so a run in which a failing key waits out its backoff, or a failed key waits for promotion, is still `failed`, and a key the graph no longer expects counts for nothing. `fryer run` exits with a status of its outcome, 4 for `failed` and 5 for `held`, as step 4.5 settles; a run that returns has ended, so none exits as `interrupted`. As no retry works a key readers see, a judged key's `previous` and a download's previous size stay None until promotion (phase 7) and probing (step 6.4).

Settled in step 6.4, in `fryer.run.probing`, `fryer.run.refresh` and `fryer.fetch.probed`: before it plans, a run probes every expected raw key readers see that it may take, and only those, since a key not fetched yet is fetched anyway: a backfill (step 6.5) probes only the raw keys it asks for and those the keys it asks for read, at any depth, so a backfill of one key asks no source after any other; each pattern's probe, named in `fryer.run.patterns`, asks after the key: `http_file.probe`, which `http_zip` shares, asks the key's url with a HEAD through the run's `HttpClient`, as paced, retried and kept to the declared hosts and `robots.txt` as a download, each redirect followed with HEAD too, and reads its ETag, Last-Modified and Content-Length. The run records one `probe` step, of no key, when it asked anything, so a probe is no key's attempt and cannot end a failure's streak. What the source says is compared with the key's newest fetch, whether readers see it or it was held: by each marker both give, the size against the bytes stored; any that differs, or none to compare, makes the key stale, as a source that sends none is fetched again and hashed, as the plan says. So is a key with no fetch on record, a source that cannot be asked, whose fetch then fails as loudly, or finds out by hashing, and a newest fetch that matches but that readers do not see and that was judged clear, which a run killed before publishing left, and which the next run takes up without fetching it. A key whose source changed takes up no download but its newest fetch, and only if it matches what the source says now: an older fetch that matches may be another file of the same size, where the size is all the source sends, and taking one up records no fetch, so a source gone back to an earlier file would be found changed again every run; such a key is downloaded again. A newest fetch that matches but was held is not fetched again, as it would only be held again: readers keep what they see and the hold stands. Each reason says which: `the source changed since run <run> fetched it: its ETag changed`. `plan()` takes these as `changed`, and a raw key readers see is current unless it is there; what reads it is then stale, as it reads a key built first, down the graph. Since step 6.3 a stale key waits for promotion, so `refreshed()` sets apart the keys whose change is only upstream data: a stale raw key, and a stale or failed table key readers see something under, a version of whose content was built by the code, config and environment it has now, and every input of which readers see is one of these or settled. Promotion judges a change of logic, and the same code on new data has none to judge, so `budgeted()` works refreshed keys at once, each after its backoff if its last attempt failed, and they do not move their asset as a whole, as no logic changed; a refreshed key waits for any key it reads that changed upstream but is left alone, as raw waiting out its backoff, `...; left for a later run, as it reads raw.example.sales 2024, which is left too`, since built from what readers see of that it would come out as readers see it, and the run would do nothing with it; any other stale key, or failed key readers see, still waits for promotion. Raw fetched again is stored by its bytes beside the old, which stay with their fetch record; raw that comes back the same bytes publishes nothing, and a table key whose inputs came back the same, so that a version of what readers see has its data id, is left as it is, unbuilt, so the next run compares with the newest fetch and nothing downstream moves. What is fetched again is judged against what readers see, and a rebuilt key against its previous version, and a key held or failed keeps readers on what they saw, with what reads it skipped, as step 6.3 settles. So a changed raw file rebuilds exactly its descendants. `fryer plan` changes nothing and reaches no source, so it probes nothing and shows raw readers see as current, though a run may find it changed; listing what a source offers by a configured pattern, for new releases at new urls, is for the sources that need it.

Settled in step 4.5, in `fryer.cli`: the `fryer` command, `fryer.cli.main:entry`, read by the standard library's argparse, has `plan`, `run` and `status`. Each prints a plain table for a person, or with `--json` the 2.7 output as `output_json` writes it. Golden files in `tests/cli/golden/` hold what each prints for the Land Registry fixture in a new space at a frozen time: the plan before the first run, that run, and the status after it, with nothing left out of the comparison, since the test fixes the run id's random part; they are written only by `python -m tests.cli.regenerate`, and each reads back through its output model to the same text, so it matches its schema in `schemas/`. fryer runs from a checkout, installed in place, so the code that runs, its datasets and its lock are one commit's. The `Code` a run is given is worked out from it: the source folder is the one holding the installed `fryer` package, `src/`; declarations come from `datasets/` beside it; the environment hash is `fryer.core.data_id`'s, of the checkout's lock and the interpreter; the git SHA is `git rev-parse HEAD`, and the tree is dirty when `git status --porcelain` lists anything, untracked files too, as an uncommitted declaration is config; the image digest is none until runs move into the image in step 11.1, which records it. Settings come from the environment and the process's user, the time from the system clock, and a run has one `HttpClient`, on httpx's own transport with the `POLITE` policy. `run()` now takes a `Budget`. `fryer plan` and `fryer run` plan through one function, `fryer.run.next_plan`, so the plan printed is the one a run would work, given the same time, holdings and budget: before it cuts, `budgeted()` sets aside the keys a run leaves alone as step 6.3 settles, which cost nothing and are never taken: a stale key, and a failed key readers see something under, `...; left as readers see it until promotion`, and a failed key still waiting out its backoff, `...; left for a later run, waiting out its backoff until 2026-11-01T03:00:00+00:00`. What reads one that readers see nothing under is left too, as the run leaves it, `...; left for a later run, as it reads raw.example.sales 2024, which is left too`, while what reads one readers see is built from what they see. So `taken` is the missing keys and the failed keys past their backoff that readers see nothing under, as far as the budget goes, in the plan's order, and the run works exactly those. Both take the budget from `--max-keys`, `--max-bytes`, `--max-minutes` and `--max-spend-gbp`, each defaulting to the daily budget: 20 keys, 5 GB, two hours and nothing spent, kept small to be gentle on the server and the sources, so a dataset's first backfill spreads over a few nights; a new key has no estimate and is held back by the key line alone. A value below zero or not a whole number, or a spend that is not a finite sum, is refused before anything is read. There is no budget in the settings. `fryer plan` and `fryer status` change nothing and judge the write location, the space a run writes to, so both need `FRYER_PATH_WRITE`. They read it as any reader does: the snapshot `current` points at and the ledger's newest export, never the database, which is the service account's alone. So a plan does not see what a run killed part way saved since the last export, which the next run takes up, and a space with no export reports no runs. `fryer status`, from `fryer.run.status`, gives the last run recorded; each hold that stands, a key whose last attempt was held while readers do not see the content it held, so content a later run published under the key, as a waiver's release will be, ends it, with that attempt's failed checks; and, for each asset in the newest snapshot, by name, its newest key in text order and when it changed: the end of the publish step of the last snapshot that gave it other keys or content, or that run's start when a later run recorded the publish, without a step. git runs without the caller's `GIT_` variables, so run from a git hook or alias, which name another repo or index, it still reads the checkout's own. Exit status: 0 when the command did what was asked; 2, argparse's own, for a command line it cannot read; 3 when the command was refused, by the settings, the graph, the checkout, git or uv, the lock, the ledger or its export, or the runner, with one line on standard error and no traceback; 4 when a run ended with a key failed and 5 when, with none failed, a key is held, after printing what it did, by `fryer.cli.main.RUN_EXITS`, the one mapping of a run's outcome to its exit. The outcome is of what stands once the run is done (step 6.3), so a run that tried nothing while a key waits out its backoff still exits 4. Anything else is a fault in fryer, and shows its traceback with Python's own 1, kept apart from 4 and 5 so a scheduler can tell a fault in fryer from a source's, and a failure from a hold, which waits for a person.

Settled in step 6.5, in `fryer.run.key_filter` and `fryer.cli`: `fryer backfill` is `fryer run` given a `KeyFilter`, so it plans through `next_plan`, works through `run()` and prints, exits and writes its JSON as a run does; its schema in `schemas/` is the run's, and its golden is a backfill of `land_registry.price_paid` 2013 in a new space. A filter is `--asset`, given once per asset, raw or table, and `--from` and `--to`, the first and last keys, both included, each part left open when not given. Each bound is a whole period in a key format of `fryer.core.period`, such as 2020, 2020-Q2, 2020-06 or 2020-06-30, and anything else is argparse's 2, and refused by `KeyFilter` itself, since part of one, such as 2013-1, names no days to ask for. Keys and bounds are compared by the days they cover, both ends included, whatever step each is written in, a period at the calendar's end running to its last day: a key is asked for when any of its days falls in the range, so `--from 2020-06` takes 2020, the year it falls in, `--to 2022` takes 2022-12, and `--from 2020-Q2 --to 2020-Q2` takes 2020-04 to 2020-06 of a monthly asset such as `police.street_crime`. A key that names no period, such as an ONS region code or a DfE release version, is in no range, so a bound leaves it out; such an asset is backfilled whole, by `--asset` alone, as its keys are few. `budgeted()` and `cut()` take the filter, and `run()` and `next_plan()` pass it on; a scheduled run passes `EVERY_KEY`. The cut chooses only a key asked for, and takes it, as ever, with every key it waits for at any depth, so asking for a table key fetches the raw it reads, asking for a raw asset builds nothing from it, and a key waited for is never worked without the asked key that uses it, even when that key is past the budget; such a key is shown held back with it, `...; left for a later run with land_registry.price_paid 2013, which waits for it`. Every other worked key is left as it is, `...; left out, as not asked for`. The filter does not reach past what a run leaves alone: a stale key still waits for promotion and a failed one its backoff, and so does what reads it. `fryer plan` takes the same filter, to preview a backfill; it keeps the daily budget, so a preview of a backfill passes the backfill's. A backfill's budget defaults to 1,000 keys, 100 GB, eight hours and nothing spent: larger, for when someone wants it done now, but with an end, so one started by hand in the day is done before the night's run, which the lock refuses while it works. An asset the graph does not declare, or a first key after the last, as `KeyFilter.backwards()` tells, is refused with exit 3 before anything is read or recorded, so a mistyped filter is not taken for one with nothing to do; a name that is not an asset's name, or a bound that is not a whole period, is argparse's 2. `fryer run` takes no filter.

Settled in step 6.6, in `fryer.run.runner` and `fryer.store.manifests`: a run, or a backfill, killed at any moment loses at most the key in flight, as `tests/run/test_resume.py` shows by stopping one on the fixture inside each step of the second key to reach it (fetch, raw stored, raw judged, build, table stored, profile, validate, the ledger given its rows) and at each moment of the publish and after it (before the publish, between the manifest's link and the swap, after the swap before the ledger is told, before the run's end, before and during the export), once with a KeyboardInterrupt and, where SIGKILL leaves what an exception would have cleared, again in a process of its own killed with SIGKILL. Each time readers see all of a publish or none of it, the ledger names only what the store holds whole, and the lock went with the process; the next run succeeds, publishes what a run never stopped would have, leaves nothing in `tmp/` and no manifest the ledger does not record, and fetches or builds again only the key in flight, none once every key is saved. One gap was found and closed: a run killed between linking its manifest and swapping `current` left a manifest readers never saw, which the next run recorded as published, marking its pending versions published, so it built every one of them again. Every run settles a publish the ledger missed before it publishes, so only the newest such manifest can be current: the next run, holding the lock, records it only if `current` names it, and otherwise discards it, through `DiskStore.discard`, which refuses the manifest readers see, so no read as of that run finds a snapshot that was never published, and its versions stay pending, taken up without a build. A promotion's publish is killed at each of the same moments in `tests/run/test_resume_promotion.py`, and is recorded once, with the publish readers see it in, whichever run told the ledger of it, with nothing built again. An export killed before its swap leaves a whole export that `current` never named, which readers never read and the next run's export supersedes.

- `fryer plan` prints the keys, their state, the reason and an estimated size, as a table or JSON. It changes nothing.
- `fryer run` executes the plan within a budget (maximum keys, duration, bytes and spend per run), so a large backfill spreads over several nights without starving the daily update.
- `fryer backfill` is the same plan with filters (asset, key range) and a larger budget, for when someone wants it done now.

**Properties:**

- **Idempotent.** Running it twice does nothing the second time.
- **Resumable.** See commit and publish above.
- **Ordered.** Upstream assets before downstream; within an asset, stale keys before missing ones and newest first, so recent data is usable while history fills in.
- **Failures are contained.** A failed or held key skips its descendants for this run. Unrelated branches of the DAG carry on.
- **Polite.** Network errors are retried with backoff, and the per-host rate limit applies to backfills too.
- **Honest exit.** The run exits non-zero if anything failed or is held.

Limit: history can be fetched only where the source still publishes it. A source that offers only its latest release (the ONS postcode directory) has history from the first fetch onwards.

### When upstream raw data changes

1. **Detect.** `probe()` compares ETag, Last-Modified or size against the last fetch record. Where a source offers none of these (see the source table), the file is downloaded and hashed.
2. **Store.** Changed bytes become a new raw object. The ledger gets a new fetch record for that key; the old record and object stay.
3. **Propagate.** The raw content hash changes, so the data id of every key that reads it changes, and exactly those keys are rebuilt. Each rebuilt key passes its new content hash on in turn; unaffected branches of the DAG are skipped.
4. **Validate.** Each rebuilt key is validated before it can be published.
5. **Publish or hold.** Keys that pass are published. A key that fails, and its descendants, keep their last good version, and an alert is sent.
6. **Record.** The ledger stores what changed: old and new hashes, and the profile differences per key.

This covers silent revisions too: Land Registry republishes past years' files, and a hash change is picked up the same way as a new file. New releases at new URLs (the postcode directory, boundary vintages, the road accident data guide) are found by a configured listing pattern in `probe()`.

Settled in step 8.4, in `fryer.fetch.listing` and `fryer.run.discovery`, for DfT's road collisions, `dft.road_collisions`: a source whose keys are `discovered` declares the step its keys are written in and a `listing`, the page that offers them. The one kind of listing so far is `links`: a page that links to each key's file at the source's `url` with the key in it. The page is read as text, so HTML and a JSON answer are read alike, and a key is the text between the url's parts before and after `{key}` that reads as a key of the step, so `last-5-years` and `provisional-2026` are passed over. The listing is on a declared host and fetched through the run's client, as politely as any file, checked against its declared media type. A page that is not UTF-8, or that links to no key, fails, so a page whose layout changed fails loudly instead of offering nothing. A run probes every such source before it lists its keys and records one `probe` step for each, of the whole asset, so it is no key's attempt. A source's keys are what it offers now together with the keys readers already see, so a key the page stops listing, as DfT's page of the last five years drops its oldest, stays expected and current, and a probe that fails leaves the source its keys and makes the run `failed`. `fryer plan` does not reach the network, so it plans a discovering source with the keys readers see, and a release added since the last run shows only once a run has found it. DfT's listing is the GOV.UK content API's JSON for the road safety open data page, which links to each final year since 2021, so a new year is found each July with no change to code or config. The years before 2021 are only in DfT's file of every year since 1979, and are left for later. The same step adds two things a headed CSV needs: `header_row = true` on a table reads its file by its header row (`fryer.clean.headed`), else by position as before, with an empty field, quoted or not, as null and a short row padded with nulls, for `raw_field_count` to catch; and `nulls` on a column lists the text the source writes for a value it does not have, such as DfT's `-1`, read as null before the column is cast or mapped. Both are part of the config hash, so adding them gives Land Registry a new config hash, and its built keys go stale, with the same content, until promotion (phase 7). The code labels come from DfT's data guide of 2025, written into the declaration's maps; a code the maps do not list fails the build, the sign to read the newest guide. Step 8.2 reuses this: the ONS postcode directory is listed by ArcGIS search results, not a page of links, and its file's url holds an item id rather than the release, so 8.2 adds a second kind of listing beside `links` that reads each release's key from its item's name, such as `ONSPD_NOV_2026.zip` as `2026-11`. That kind cannot build a key's url from the source's `url` and the key, as the fetch does now, and a probe offers keys alone, so 8.2 also has to carry each key's url from the listing to the fetch: a probe offers a url with each key, and since a key kept from what readers see, after a failed probe or in a plan, has no listing to take it from, the url is recorded with the key when it is first fetched, such as in its raw manifest, and read back from there. The probe step, the keys kept from what readers see, the failure rules and the plan's view stay as they are.

Settled in step 8.2, in `fryer.fetch.arcgis_items`, `fryer.fetch.located` and `fryer.run.discovery`, for the ONS postcode directory, `ons.postcode_directory`: a second kind of listing, `arcgis_items`, reads ArcGIS Online's search results as JSON. Each item whose file's name fits one of the listing's `names`, in strftime codes such as `ONSPD_%b_%Y.zip`, is a release keyed by its period, `ONSPD_NOV_2026.zip` as `2026-11`; any other item, such as a user guide, is passed over, as is a release before the listing's `start`. Its file is at the listing's `file_url` with the item's id in it, quoted whole, and two items of one release fail the listing, recorded as its error, rather than have a run guess. Such a source declares no `url`, since no key gives its file's place. A listing now offers each key with its file's url, and every fetch and probe is given a `Located`, the key and its url, by `fryer.fetch.located:locate`: a source with a url has each key at it, as before; one whose listing of items gives each key its url has each key where this run's listing said, and else where the key's newest fetch record says it was fetched from; any other source without a url fails its fetch, as before, rather than go on from the ledger. That record already keeps the url as asked for, so a key kept from what readers see, after a failed probe or once its release leaves the search, is found again with nothing new stored, and a key neither listed nor ever fetched fails its fetch. The listing comes first, so an item republished under a new id is asked after there. A probe keeps the url it asked, as a fetch record does, and a key whose probe asked elsewhere than its newest fetch is stale, its file moved, however alike its markers are, since ArcGIS sends size alone and a new file can be the same size; nor is a fetch from the old url taken up as what the source offers now, so the key is fetched at its new item. The search is of the ONS's own items, newest first, a hundred to a page, read one page only; it held 66 on 2026-12-24, so releases fall off it from about 2031, which loses nothing read since the start. The directory itself is one zip a release, about 254 MB, its whole table the member `Data/ONSPD_<MON>_<YEAR>_UK.csv`, about 1.5 GB, beside the same rows cut by postcode area, code lists and the user guide, all kept unread. Each release names a column of current areas by the year of the areas it holds, as `lad26cd`, and adds and drops columns: May, August and November 2026 each have a different header. So the table names each column by what it holds, `local_authority_district_code`, with the release's header name as its `source_name`; a release whose header differs fails the build naming the column, and `start` is the oldest release read so, November 2026. Since every key of an asset is built by its one declaration, and the keys readers see stay expected, a column renamed by a new release declares its new name in `also_named`, beside its `source_name`: a file is read by whichever of the column's names its header has, refused if it has two, and `fryer.clean.table` resolves them for every config-driven build. `also_named` only lets a file so headed build, never changes what one holds, so it is left out of the config hash, as `bounds` is, and naming one rebuilds no release already read. This step leaves a column a new release adds or drops, which one declaration cannot read in both releases, failing its build; step 8.2b, below, settles it. Moving `start` forward does not retire them, as the keys readers see are kept whatever the listing offers. A new release is found without a code change; it builds without one only when its header is unchanged, and with a change to config alone when it renames columns. The step adds the `gss_code` kind, a capital letter and eight digits, as every GSS code and pseudo code is, attached to the area columns that hold one in every country, while `lsoa_code` stays England's and Wales's alone. Checked against the real source on 2026-12-24: `robots.txt` allows all, the search answers `application/json;charset=utf-8`, a HEAD of an item's file answers 200 with its size and no ETag or Last-Modified, so a probe compares size alone, and a GET redirects on the same host to a signed url, kept as the fetch's `final_url` without the signature's query, by the rule `fryer.fetch.hosts:recorded` settles in step 8.3 for every url the client stores or names, so no credential reaches the exported ledger. The file is CRLF, quotes every text field and leaves the coordinates and index ranks unquoted; it writes 99.999999 and 0.000000 for the latitude and longitude of a postcode with no grid reference, as in the Channel Islands and the Isle of Man, and 0 for an index rank it does not have, each read as null. The fixture is invented in that form: postcodes in the area Q, which no UK postcode uses, and area codes numbered from 999 within their entity. Decided on review: a column a release adds or drops will be declared absent before or after a given key, and null there, so one asset covers every release; step 8.2b builds it.

Settled in step 8.2b, in `fryer.core.declaration` and `fryer.clean.table`, for a column a release adds or drops: a column declares `first_key`, the first key whose file has it, and `last_key`, the last, either end open when not given. A key outside them must not have the column, by any of its names, or by its own unless a column the key holds reads that header, as a release may give a dropped column's name to a new one, and is refused naming the header if it does, as a range declared wrong would otherwise null what the file holds; a key inside them must have it, as every column must. The column is null text in a key outside them, cast and mapped as any other, so it is null of its declared type and every key's table has one schema, which `columns_match` judges as before. Keys are compared as text, as a step's keys sort in time order, so the declaration refuses a range on an asset whose keys have no step, static or collected, ends that are not keys of its step, a last key before the first, and a range on a table with a build of its own, which `clean_table` does not read. A column that is never null cannot be absent anywhere: a primary key column, a shape, and a column of a kind that attaches `not_null`, `money_gbp` and `event_date`, kept in `fryer.core.vocabulary` as `NEVER_NULL_KINDS` and checked as the declaration loads, so no new word reaches a build. The widths the raw checks count follow the key: a headed file's `raw_field_count`, and the fields of a zip's members with no header row, are those of the columns the key's file has, as `Table.source_names_in` gives them, which the readers by position read by too. Unlike `also_named`, a range is in the config hash where it is declared, and a column with neither end hashes as it did before ranges, so no asset declaring none changes: a range decides what a key holds, as one narrowed past a key built while the column was open, by a `last_key` moved before it or a `first_key` after it, would null a column that key's file has, so the key must be rebuilt, and refused, rather than keep values its declaration denies until a rebuild for some other reason refuses it. So declaring a column dropped rebuilds every key once, each coming out as readers see it and aliased (step 7.3) while the range is declared right; a column added is a column more in every key, so its declaration changes the config hash too and every key rebuilds with it null where its file lacks it, as intended, and a release that drops one column usually adds another, so the two cost one rebuild. The code of every config-driven build changes, so each such key's code hash changes once, as any change to the build does; no golden changes. `ons.postcode_directory`'s declaration says how a release that adds or drops a column is declared, and the step proves it with an invented later release, `examples/ons.postcode_directory/releases/2027-02`, that drops `ttwa15cd` and adds `ttwa25cd`, built beside November 2026 under one declaration that declares them so. No real column change is declared yet: the start is November 2026, the oldest release read, so no release the asset reads differs from it, and declaring the changes of May and August 2026, so that the start can move back, needs their headers read from the source.

**When a source changes shape.** A new or missing column fails the structure validators and holds the key. The fix is a config change in a pull request. All keys of an asset share one schema, and changing it changes the config hash, so the whole asset is rebuilt and moves together.

### Validation

Data is validated twice: raw before it is used, and built data before it is published. A build writes an unpublished object, validators run on it, and only then may a snapshot point to it. So validation happens after writing but before anyone can read the result, which also works for data too large to hold in memory.

**One shared library of validators.** Each validator is a small pure function with a name and parameters, returning pass or fail with the measured and expected values. Datasets select them by name in config; none is written per dataset.

| Family | Validators |
|---|---|
| Raw | HTTP status, content type, non-empty, size against the previous fetch, archive integrity, published checksum where the source gives one, expected header row |
| Structure | Columns present, types, nullability, no unexpected columns, enum membership |
| Keys | Primary key unique and not null; rows belong to their key; foreign keys resolve against another asset (postcodes against the postcode directory), with a tolerance |
| Dates | Within the allowed range, not in the future, parse rate, no gaps in a series, latest date within the freshness limit |
| Completeness | Row count bounds; row count change against the previous version; null rate per column and its change |
| Values | Numeric ranges, allowed sets, patterns (postcode format), coordinates inside the UK |
| Distribution | Mean, standard deviation, min, max, quantiles, median, skew, kurtosis, distinct count and category shares, each compared with a baseline |
| Reconciliation | An aggregate sums back to its base table; a join neither drops nor multiplies rows |
| Geometry | Valid shapes, expected coordinate system, inside expected bounds |
| Text | Not empty, valid encoding, length, leftover markup, duplicate rate, language share |

**Sharing across datasets works at two levels:**

- **Column kinds.** A column is declared as a kind (`postcode`, `lsoa_code`, `money_gbp`, `event_date`, `latitude`) and receives that kind's validators automatically. Declaring a postcode column in a new dataset is one word of config.
- **Suites.** Named bundles for a whole table shape, such as `monthly_series`, attached by name.

**A profile is computed for every key, always.** One pass over the built data records the distribution statistics above for every column and stores them in the ledger. The profile has three uses:

- Distribution validators compare the new profile with the previous version of the same key and with neighbouring keys (the last twelve months, say).
- The promotion report shows what changed in plain terms ("mean price up 0.3%, 41 more rows"), not just "hash differs".
- The status page plots the statistics over time.

**Every validator blocks, including the statistical ones.** A failure holds the key: the last good version stays, downstream is not updated, and an alert is sent. The held object is kept, unpublished, so it can be inspected. A failed raw check quarantines the raw object; the bytes are kept as evidence but nothing is built from them.

Blocking on statistics needs three things to be workable:

- **A baseline before a comparison.** A drift validator compares a key with its previous version and its neighbours, so it applies only once a configured minimum of neighbouring keys exists. Until then, during the first backfill, the key is gated by the absolute bounds in config. Every distribution validator therefore needs absolute bounds declared from day one.
- **A way to accept a genuine outlier.** Skew and kurtosis are dominated by a handful of extreme values, and house prices are heavy-tailed: one very large sale moves the kurtosis of a whole month. When a held key turns out to be real data, it is released by a waiver: an entry committed to the repo naming the asset, key, validator, content hash, measured value and reason. Naming the content hash means a waiver cannot excuse a different anomaly later. It goes through a pull request like any other change. Nobody edits production to release a key.
- **Cheap re-judging.** Because the profile is stored, a waiver or a changed threshold is applied to held keys by re-reading their profiles. Nothing is rebuilt.

The alert for a held key states the validator, the measured and expected values, and the exact waiver entry that would release it.

**At scale:**

- Validators are aggregate queries that stream; none loads a table.
- Profiles store the underlying sums per key, so the mean, standard deviation, skew and kurtosis of a whole asset are combined exactly from its keys without rescanning. Quantiles are combined approximately from sketches.
- What a profile holds, settled in step 2.6: the row count, and for every column its count of values and of nulls. A number column adds its minimum, maximum and central moments, which combine stably where raw power sums lose precision on values as large as prices. A time column adds its earliest and latest. A text column adds its distinct count, its shortest and longest lengths, and how often each value occurs where the values are a fixed set. A flag column adds its count of true. The quantile sketch is added in step 5.1, with the library that computes it.
- Settled in step 5.1: `fryer.validate.profiler` profiles a key in one streaming pass: its queries share one cached read of the data and run together on the polars streaming engine. NaN and infinity in a number column are counted apart, as its non-finite count, and kept out of its null count, moments and sketch, since no statistic has a meaning for them. An integer column that is an identifier has no moments or sketch: it holds its nulls and its minimum and maximum as exact integers, which a float would round above 2^53. `profile_data` is told which columns are identifiers, with no default, and refuses one that is not an integer column of the data; from step 5.5 the column kinds will say. Every other integer column is profiled as a float number. A time without a zone is refused, a time in another zone is taken to UTC, and only an enum column counts its values, every declared one included. `fryer.validate.combine` combines keys into their asset: counts, nulls, non-finite counts, extremes, lengths, value counts and sketches exactly, an identifier's extremes as integers, and central moments by Pébay's pairwise formulas, so they equal a profile of all the rows at once up to rounding of about float precision times the values' size times their spread, rather than times the size squared as raw power sums would give. A number column whose values are close together near 2^53 or beyond loses its moments to that rounding, and is refused as if its values were too far apart; an integer identifier is not, since it has no moments. A free text column's distinct count is not known for a combination, so it is left empty. The quantile sketch needs no library: `fryer.validate.sketch` counts values in buckets of a logarithmic scale, as DDSketch does, so sketches add exactly, and every quantile is within 1% of the true value at its rank, relative to that value, out to the largest float; below the smallest normal float, about 2.2e-308, add the 5e-324 gap between floats there. Values so far apart that their central moments overflow a float are refused, with the column named, rather than stored as infinity or NaN. A fix made in the batch of steps 5.2 to 5.4: polars gives no skew or kurtosis, but NaN or infinity, when a column's spread is within a couple of floats of its mean, as hypothesis found for two prices, 1e9 and the next float above it, which the profiler then refused as overflowing. Now, when the standard deviation is within 16 floats of the mean and polars's ratio is not finite, the third and fourth moments are taken as zero, being too small to tell from it; a deterministic test profiles exactly that example. A column whose moments overflow is still refused. A fix made after CI failed now and then on a profile of six prices near a billion: polars's variance, skew and kurtosis merge their threads' partial moments in whatever order the threads finish, so with four threads the last digits changed from run to run. The profiler now takes the central moments itself, in a second pass inside the same query, as sums of powers of each value's deviation from polars's mean, corrected exactly for that mean's own rounding, so they round far less and no longer depend on the threads. The third and fourth moments are still taken as zero where the spread is within 16 floats of the mean, or its fourth power is below the smallest normal float. On the real Land Registry 2002, 1,352,001 rows, a profile took 0.76 s against 0.80 s before.
- Changed in the batch of steps 5.2 to 5.4, a change to the 2.6 contract that both owners agree: `Subject` gains `judged_at`, the time the key is judged, in UTC, which the runner takes from its Clock when it judges the key and stores with the run (step 5.7), so that re-judging from a stored profile (step 5.8) gives the same answer; no validator reads the clock, and a `Subject` refuses a time not in UTC. `Subject.baseline` becomes a `Baseline`, a frozen model of `previous`, the profile of the key's previous version, `None` until it is first published, and `neighbours`, a tuple of other keys' profiles, so the validators of a change between versions can tell the previous version from the neighbours.
- Settled in step 5.2: dataframely 3.1.4 was chosen over pandera, pinned exactly since it judges data; it brings numpy with it as well as polars. It is used only for what it does without reading a row: its column types say which polars dtype holds each declared dtype, a datetime as `Datetime(us, UTC)`, so another unit, zone or width fails. Every check that reads rows is a plain polars aggregate on the streaming engine, because dataframely's `validate` and `filter` evaluate a rule per row and collect the rows that fail. The structure validators are in `fryer.validate.structure`: `columns_match` passes when the data has exactly the declared columns, in any order, and measures the columns it has; `column_type` judges one column's dtype from the schema alone; `not_null` reads one column's null count from the profile, so a waiver re-judges it with no scan, and a NaN is not a null. The key validators are in `fryer.validate.primary_key`: `primary_key_unique` counts the rows whose key another row has, by a group-by on the key as one struct, and `primary_key_not_null` counts the rows with a null in any key column. Each takes one column, or a tuple of distinct ones, as its parameters, as config gives them; one per column means a check names its column. A column a validator judges that the data lacks is measured as nothing and fails, and `columns_match` names it. Making these validators from a declaration's table, and enum membership, wait for column kinds and suites (step 5.5), since the declaration does not yet say which columns may be null.
- Settled in step 5.3: the date validators are in `fryer.validate.dates`, the value validators in `fryer.validate.values`, and `null_rate` joins `row_count_bounds` in `fryer.validate.completeness`. Every one judges a single column, named in the check, and reads the profile where it holds what is judged, so a waiver or a changed threshold re-judges it with no scan. `date_range` takes an earliest and a latest date, both included, as TOML writes dates, and judges the profile's earliest and latest by their day in UTC; it measures them as `<earliest> to <latest>`. `no_date_gaps` takes an interval, `day`, `month` or `year`, and counts the periods missing between the first and the last date, both included; it takes the extremes from the profile and counts the distinct periods, in UTC, in one streaming aggregate. `null_rate` takes a maximum share of rows, from 0 to 1, both included; it is the null count over the row count from the profile, and 0 for a key without rows, whose emptiness `row_count_bounds` judges. `value_range` takes a low and a high, both included and both required, an open side being written `inf`, which TOML can write; NaN is refused as a bound. It judges a number's or an identifier's extremes from the profile, and a NaN or an infinity in the column fails it whatever the bounds, since no value that is not finite is within a range; it measures `<minimum> to <maximum>`, with `, <n> not finite` when there are any. `allowed_values` takes a non-empty tuple of distinct values and counts the rows whose text value is not one of them; an enum's are counted from its profile, and any other text column's in one streaming aggregate. A null is in range and allowed, since `not_null` and `null_rate` judge nulls; a column with no values passes `date_range`, `no_date_gaps` and `value_range`. A column that is missing, or not of the kind a validator judges, is measured as nothing and fails, and `columns_match` or `column_type` names why. Not built here: a parse rate, since cleaning reads text strictly (step 4.2) and a built date that did not parse fails its build; a pattern such as a postcode's format, since regular expressions are not used here and a postcode's rule comes with its column kind (step 5.5); coordinates inside the UK, which as a box are two `value_range` checks given by the latitude and longitude kinds (step 5.5), and as the UK's outline need the geometry validators. Built in the same batch, once the 2.6 contract was changed for them (below): `not_in_the_future` takes a column and fails when its latest date, from the profile, is after the day `Subject.judged_at` falls on in UTC, so a time later that day passes, as `date_range` judges by the day; it measures the latest date and expects `no date after <day>`. `freshness` takes a column and a `limit` of whole days, which config writes in ISO 8601, such as `P45D`, since TOML has no duration, and passes when the column's latest date is at most `limit` before the latest day the key could reach: the day it is judged, or, for a key that is a period already over, such as `2015` or `2024-03`, the last day of that period, so a past key is not stale for being past; that last day comes from the calendar, so a key in year 9999, the last a key can name, is judged too. Each step writes its keys in its own format, so at most one reads a key as a period; a key that is not one, such as `all`, is judged against the day it is judged. The publication lag needs no parameter of its own: `lag_steps` (step 2.10) already keeps a period from being a key until its data is out, so the limit is only how far short of its period a key's data may stop; a key that is not a period has its lag inside the limit. `row_count_change` and `null_rate_change`, in `fryer.validate.completeness`, judge the key's row count, and one column's null rate, against `Subject.baseline.previous` alone, not the neighbours, since keys of an asset may differ in size where one key's versions should not; they take `max_change` and `change`, `share` or `amount`, as the drift validators do, and share their arithmetic. A key with no previous version, or whose previous version lacks the column or, for `null_rate_change`, has no rows and so no null rate, passes, and the expected text says it is judged once a previous version holds it. A missing column fails and is measured as nothing. A column of nulls passes `not_in_the_future` and `freshness`, as it passes `date_range`. Their thresholds are parameters, outside the config hash (step 2.12).
- Settled in step 5.4: the distribution validators are in `fryer.validate.distribution`, one validator and one name per statistic, so a waiver names which statistic it excuses: `mean`, `standard_deviation`, `skew`, `kurtosis`, `minimum`, `maximum`, `median` and `quantile`, which takes a `fraction` from 0 to 1, judge a number column's finite values; `distinct_count` judges a text column; `category_share` takes a `category` and judges its share of an enum column's values, not its rows, since `null_rate` judges the nulls. Every one reads the profile alone, so a waiver or a changed threshold re-judges it with no scan. The standard deviation, skew and kurtosis are the population's, as polars gives them, and the kurtosis is Pearson's, 3 for a normal distribution; the median and quantiles come from the sketch, so are within its 1%: a quantile is the value at its rank, rounded down, and the median of an even count is the mean of the middle two, so within 1% unless one is negative and the other positive. A column whose spread is too small for the profile to hold its fourth moment has no skew or kurtosis to measure, and passes them. They share `fryer.validate.drift`, and every one takes the same five thresholds, none with a default: `low` and `high`, the absolute bounds, both included; `max_change`; `change`, which says whether `max_change` is a `share` of the baseline, which suits a scale such as a price that grows over the years, or an `amount` in the statistic's units, which a statistic centred on zero such as skew needs, since a share of nothing allows no change; and `minimum_baseline`, at least 1. The bounds always apply. Once at least `minimum_baseline` profiles of `Subject.baseline` hold the statistic, the key must also be within `max_change` of their median, both ends included; until then, as through the first backfill, the bounds alone judge it, and the check's expected text says how many baseline keys hold it so far. The median, not the mean, so one odd neighbour does not move the baseline. A baseline key whose column is missing, of another kind, or holds nothing to measure does not count. A key whose column holds nothing to measure, all nulls, or a constant column's skew and kurtosis, passes, as a column with no values passes `value_range`; a missing column, one of another kind, or a category the enum does not declare is measured as nothing and fails. The thresholds are the validators' parameters, which the config hash leaves out (step 2.12). The previous version and the neighbours are judged alike: drift reads `Subject.baseline.profiles()`, the previous version, when there is one, then the neighbours, and the previous version counts towards `minimum_baseline`. A flag column's share of true is not judged, since the plan's list does not name it.
- Settled in step 5.5: a declaration names a column's kind, its bounds' statistics and a table's suites as plain words, and the words they may be are in `fryer.core.vocabulary`, as `ColumnKind`, `BoundStatistic` and `Suite`, which `load_declaration` checks, so a declaration refuses an unknown one as it loads and lists every such problem at once. The loader moved from `fryer.core.declaration` to `fryer.core.load` for this: the code hash follows every import, and every build reaches the declaration, so a new kind, suite or statistic there would give every key of every table a new data id though no built row could differ; a test holds the core modules the config-driven build reaches to `fryer.core.declaration`, `frozen`, `ordered` and `period`, and no validator. What the words attach is in `fryer.validate`. The kinds are `identifier`, `money_gbp`, `event_date`, `postcode`, `lsoa_code`, `latitude` and `longitude`, and each holds only certain dtypes, refused otherwise when the declaration loads: an identifier only `i64`, as the profiler keeps exact extremes only for an integer, money `i64` or `f64`, an event date `date` or `datetime`, a postcode and an LSOA code `str`, a latitude and a longitude `f64`. The text kinds come with the text validators (step 15.4). A kind decides whether its column may be null, as the declaration has no nullable field: `money_gbp` attaches `not_null` and `value_range` from 0, `event_date` attaches `not_null` and `not_in_the_future`, `postcode` and `lsoa_code` attach `text_format`, `latitude` and `longitude` a `value_range` around the UK, the Channel Islands and the Isle of Man as a box, 49 to 61 and -8.7 to 1.8, and `identifier` attaches nothing, but `fryer.validate.kinds.identifier_columns` gives the columns `profile_data` is told are identifiers. `text_format`, in `fryer.validate.formats`, takes a `format`, `postcode` or `lsoa_code`, and counts the rows that fit none of its shapes, read character by character with polars string methods, since regular expressions are not used here: a postcode is an outward code of a letter or two, a digit and an optional digit or letter, one space, then a digit and two letters, in capitals, as Land Registry writes it; an LSOA code is `E01` or `W01` and six digits, England's and Wales's. A null fits, as `not_null` judges nulls. A suite is a bundle for a whole table shape: `daily_series`, `monthly_series` and `yearly_series` attach `no_date_gaps` to every `event_date` column, judged within each key. A key is judged alone, so no gap of a whole key could be found within it; for a range of period keys the interval judged is therefore the finer of the suite's own and the one a step below the key's: a month within a year or a quarter key, a day within a month key, and a day within a day key, since no interval is finer, which leaves such a suite nothing to find there until a source keyed by day needs hours. So a yearly series keyed by year is judged for a missing month, a monthly series keyed by year keeps months, and a daily series keeps days. A key that is not a period, such as `all`, may hold the whole series, so the suite's own interval is judged in it. `no_date_gaps` judges a key that is a period across the whole of it, which it reads as `freshness` does: from the period's first day and, once the period is over, to its last, so a year lacking January or December, or cut off halfway, fails as one lacking a month between would. A period still filling is judged only to its latest date, since how far short of the day judged it may stop is the `freshness` limit. A key that is not a period is judged between its first and last dates, as step 5.3 settled; a column without dates still has no gap. `table_validators` takes the declaration's keys for this. A table is one series, so it names one suite at most, since two would give two `no_date_gaps` checks on one column that a waiver could not tell apart, and a table that names a suite but has no such column is refused. `fryer.validate.attached.table_validators` gives every validator a table's declaration attaches, with its parameters: `columns_match` on every column, `primary_key_unique` and `primary_key_not_null` on the primary key, and for each column in order `column_type`, `allowed_values` with its map's labels when it has a map, its kind's validators and its bounds' validators, then each suite's. A column declares bounds as the plan's example writes them, `bounds = { median = [20_000, 2_000_000] }`: by statistic, `mean`, `standard_deviation`, `skew`, `kurtosis`, `minimum`, `maximum` or `median`, the lowest and highest it may be, both included and in order, and only on a number column that is not an identifier. These are the absolute bounds that gate a key from day one; they attach that statistic's validator with no drift settings, so the bounds alone judge it, for ever. `max_change`, `change` and `minimum_baseline` of a distribution validator are still required, but may now be given all as None, and only all together; a declared drift comes with validators declared with their parameters. `refuse_unordered` moved to `fryer.core.ordered`, so the declaration refuses bounds out of order without reaching the validators. The bounds are left out of the config hash, as the suites and validators are; a column's kind stays in it, as step 2.12 settled. `quantile`, `distinct_count` and `category_share` take more than bounds, so they wait for validators declared with their parameters. The Land Registry declaration gets `not_null` on its price and date, the price at least 0, no date after the day it is judged, a postcode format, its five maps' labels and `yearly_series`, so a year missing a whole month fails; its fixture gained a synthetic sale in each month it lacked, 24 rows across its two years, and passes every one.
- Settled in step 5.6: a raw file is judged by its bytes, as stored, before it is published or anything is built from it, by raw validators in `fryer.validate`: `RawValidator`, in `fryer.validate.raw`, is a frozen model whose fields are its parameters, as a `Validator` is, and returns the same `Check`, but judges a `RawSubject`, which reads the stored bytes as a stream and holds their size and the size of what readers see now under the key, None until one is published; a raw file has no profile or rows to give a `Subject`. This adds to the 2.6 contract and changes nothing in it. The validators, in `fryer.validate.raw_checks`, add four names to `ValidatorName`: `raw_not_empty`; `raw_not_html`, which fails a file that opens, after a byte order mark and whitespace, as an HTML page, since a server can send an error page under the type it was asked for, which the fetch's check of the type lets through; `raw_size_change`, which takes `max_shrink`, a share from 0 to 1, and fails a file smaller than what readers see now by more than that share, rounded up to a whole byte, and judges only a shrink, since a file of the current period, such as this year's Land Registry file, grows through it, while a cut-off download or a stub is smaller than what it replaces; and `raw_field_count`, which takes `fields` and counts, a row at a time with Python's `csv` module in strict mode, the rows with another number of fields, a blank line included, and fails a file that is not UTF-8 or not CSV, a quote left open for one, measuring why; it drops a byte order mark, as the build does, or the first field's opening quote would not be read as one. The raw validators are in `RAW_VALIDATORS` in `fryer.validate.registry`, beside `VALIDATORS`; between them they hold every `ValidatorName` once, and `load_validator` refuses a raw name with a `RegistryError`, since it gives a validator of a built key. A parse rate is not judged, as step 5.3 settles. The HTTP status, content type and an empty body are refused by the fetch already (step 4.1), and archive integrity and published checksums wait for a source that needs them. No config names a raw validator: `fryer.validate.raw_attached.raw_validators` attaches them from the declaration, `raw_not_empty` to every source; `raw_size_change` to every source with the source's own `max_shrink`, the one raw setting, a field of `[source]` above 0 and below 1, refused otherwise as the declaration loads, and 0.5 when it is not written, since half is a cut-off download or a stub and a revision moves a file by far less, and a threshold, so left out of the config hash, as bounds and suites are, and tuning it changes no data id; and `raw_not_html` and `raw_field_count`, with a field per declared column, to a source the config-driven build reads as a table, one with `[table]` and no build of its own; a build of its own reads its file as it likes, so no shape is declared to judge. A quarantine needs no new contract: `fryer.run.quarantine.judge_download` judges a download that `record_fetch` has stored, so its bytes are kept whatever it finds, and returns a `RawJudgement` of the raw key, its content hash and every check. `cleared_content()` is the one way to the content hash a run may publish under the key and build from, and refuses a download that failed any check with a `QuarantineError` naming them; `result()` is a `Built`, or a `Held` with the failed checks, as a held built key is; `check_rows()` gives the ledger's `CheckRow`s, by the raw content hash, as a built key's are by its. So a quarantined download is a fetch in `fetches`, its checks in `checks`, a held step of its key in `steps`, a `Held` in the run's output, and absent from the snapshot. The planner then finds the raw key failed, as held, and fetches it again, while readers, and every table built from the key, keep what the snapshot holds. Raw keys have no data id, so no `VersionRow` is written for them and `VersionStatus` is unchanged. What the runner does with these, judging each download as it is fetched, recording the step and skipping what reads a quarantined key, is steps 4.4, 5.7 and 6.3.
- Settled in step 5.7: the runner judges every key it makes before it can be published, raw and built alike, through one `Judgement`, in `fryer.run.judgement`, of the key, its new content hash and every check, which gives the run's `Built` or `Held` and the ledger's `CheckRow`s; `RawJudgement` of step 5.6 is one, with `cleared_content()` besides. A download is stored, then judged by its raw validators against the size of what readers see under the key, and its fetch row, fetch step, checks and a `validate` step are recorded in one transaction, so no download is on record unjudged. A table key is built, then profiled from the object as stored, `DiskStore.scan_object`, with the identifiers its column kinds name, then judged by `table_validators` with its declaration's keys, as a `Subject` whose `judged_at` is the run's Clock as the key is judged, kept as the start of its `validate` step, so re-judging from the stored profile (step 5.8) judges it at the same time with no new column. Its `Baseline` comes from profiles the ledger holds: `previous` is the profile of the content readers see under the key, None if there is none or it was published before profiles were stored, and `neighbours` are the profiles of up to twelve other keys of the asset that readers will see once the run publishes, the snapshot's and those this run has passed so far, nearest first by place in the asset's expected keys and the newer on a tie, as estimates choose (step 6.2); a held key is no neighbour. Its version, inputs, build step, profile, profile step, checks and validate step are recorded together, so no version is taken up unjudged, and a version is recorded `pending` if every check passed and `held` if any failed. A key that fails a check is held: a `Held` in the run's output, a `held` validate step, its content kept unpublished to be inspected or waived, and no pointer, so readers keep what they see; every key reading it this run is skipped, as for a failed key. A profile that cannot be made or stored fails the key at a `profile` step, recorded with its build step in one transaction, with no version recorded; a stored profile its baseline needs that does not read back, as one a newer fryer stored with a statistic this one lacks, fails the key at its `validate` step, recorded with its build and profile steps, and not the run, and is not left out of the baseline, which would judge the key by less than its checks say. A download is taken up by a later run only if the run that fetched it recorded checks of it and all passed, so a quarantined download, or one fetched before checks were recorded, is fetched again. A run ends `failed` if any key failed, else `held` if any was held, else `succeeded`, of what stands as step 6.3 settles. A profile is stored as the ledger's `ProfileRow`s and read back by `fryer.validate.profile_rows`, as step 5.8 settles; a `ProfileRowsError` is a `ProfileError`, so a profile it refuses to store, or stored rows it refuses to read, fail the key as above. A profile is recorded once per content hash, the first time it is made, since a profile describes content whichever run built it, and the streaming engine can round a moment differently from one pass to the next, so the same content profiled twice need not give equal floats; content whose profile the ledger holds is not profiled again but judged by the profile kept, so the checks recorded agree with the profile re-judged (step 5.8). `fryer.run.alert.hold_alert` gives what a person reads of one hold, for the run's summary (step 11.3): the key and the content held, each failed check with what it measured and expected, what readers keep under the key, or that nothing was published under it, and that what reads it was not built; and, for each failed check, the exact `[[waivers]]` entry of step 5.8 that would release it, its `reason` left empty, which `load_waivers` refuses, for the person who finds the data real to write, or, for a check that measured nothing or a raw check, that no waiver releases it. As the runner works no key readers already see (step 6.3 leaves those for promotion), nothing is yet published under a key it judges, so `previous` and a download's previous size are None until promotion (phase 7) and probing (step 6.4) work such keys.
- Settled in step 5.8: waivers are committed in `waivers.toml` at the root of the repo, as the target layout has it, one `[[waivers]]` table each, read by `fryer.validate.waiver.load_waivers`. It is outside every declaration, so outside the config hash: a waiver releases a key and changes nothing that is built. An entry names the `asset`, `key`, `content_hash`, `validator`, `column_name`, left out for a check of the whole table since TOML has no null, `measured`, the check's text exactly, and a non-empty `reason`, the fields of the ledger's `waivers` row but its run, which `Waiver.row` adds when a run applies it. A waiver excuses a check only when it failed and every one of those matches, so it cannot excuse rebuilt content, another key, another check or a later measurement. A check that measured nothing, such as of a missing column, cannot be waived, since that is a config fix; nor can a raw validator, which quarantines a download rather than holding a key. Two waivers of one check of one object are refused as the file loads. Re-judging is `fryer.validate.rejudge.rejudge`, a pure function of a `StoredJudgement`, what is kept when the key is held: its key, content hash, profile, the baseline and the time it was judged with, and its checks; with today's validators and today's waivers. The runner of step 5.7 does not call it yet, nor `waive`, nor load `waivers.toml`, and the ledger keeps the profile, the checks and the time judged but not which neighbours made the baseline: putting waivers into the runner, so a held key is released by the next run with no rebuild and the release is recorded as `waivers` rows, is done in neither step 5.7 nor 5.8, and is left for the owners to give a step. It returns a `Ruling`, apart from the runner's `Judgement` of new content, which applies no waiver: every check as it stands now, the waivers that excuse a failing one, for the ledger, the checks still failing, and a verdict, `passed`, `held` or `data_needed`. `fryer.validate.rejudge.READS` says, for every validator of a built key, whether it judges by the profile or by the data. One that reads the profile is run again on the stored profile, so a changed threshold, a validator added or one dropped takes effect with no rebuild. One that reads the data, its rows or its schema, cannot be: `columns_match`, `column_type`, `primary_key_unique`, `primary_key_not_null`, `no_date_gaps`, `text_format` and `allowed_values`, which reads an enum's counts from the profile but free text's from the rows, so is taken as reading the data. Its stored check stands, failing until a waiver matches it, but only while as many validators of its name are configured as there are stored checks of it, since which column such a validator judges cannot be known without running it. One dropped since, every validator of its name gone, no longer holds the key, as a profile validator dropped does not. One whose count changed, added, dropped from two to one or replaced by another, cannot be matched to what it judged, so its stored checks no longer stand, and when nothing else fails the verdict is `data_needed`, since only judging the rows again can release the key. Anything still failing holds the key whatever reads the rows. Re-judging gives a validator data that fails as soon as it is read, so one taken to read the profile alone cannot pass on rows that are not there. `fryer.validate.rejudge.waive` applies the waivers to the checks of a key judged with its rows, the same way, so, once the runner calls it, a key rebuilt to the same content is released by the same waiver. A profile is stored as the ledger's `profiles` rows by `fryer.validate.profile_rows`, and read back exactly: one row per field of a column's profile, named by `Statistic`, a value counted or a sketch bucket's index in the row's category. The row count is not a row, since every column's values and nulls add up to it, so a profile with no columns is refused. A stored value is a float, which rounds a whole number above 2 ** 53, such as a large identifier or a time in microseconds since 1970, so each extreme of an identifier and each time is stored as the float a person reads and the whole remainder the rounding took off, which is exact. Rows that do not read back to themselves, a statistic of another kind, a category where none belongs, a missing statistic or a fraction where a count belongs, are refused. The ledger's `profiles` columns are unchanged; only what the category holds is settled here.
- Settled in step 5.8b: `fryer run` loads `waivers.toml` from its checkout before anything is fetched, so a file that does not load refuses the run, exit 3, with nothing written, and hands the waivers to the runner. Before it plans, a run judges again every table key whose last attempt was held by its checks, whatever its backoff, since judging what was kept costs no fetch and no build, but for one that reads, at any depth, raw the probe found changed (step 6.4): the plan builds that again from what the source sends now, once its backoff has passed, so what it replaces is not released, to be built over in the same run, nor left pending: only the version that attempt held, of the data id the key would be built with now from what readers see, and whose content the store still holds, as built again it would come out the same. It is re-judged by `fryer.validate.rejudge.rejudge` with today's validators and waivers, from the profile the ledger holds, the checks that attempt recorded and the time its `validate` step started; the ledger does not keep which keys made the baseline, so the baseline is the one the key would be compared with now, as a rebuild would be, which `fryer.run.release.stored_judgement` puts together. `held` leaves the key as it was, recording nothing, to be built again once its backoff has passed, as before. `passed` releases it. `data_needed` judges the rows of the content as stored, with every validator, as a new key is judged, so it too needs no rebuild. Either is recorded as the run's own `validate` step, every check as it stands, the waived ones still failed as measured, a `waivers` row for each waiver applied, made by `Waiver.row`, and a new version row of the same content and data id, `pending` if released, `held` if not, so the held version stays on record as it was and a release is published with the rest of the run, as any pending version is; the run's output has it as `succeeded`, and what reads it is built in the same run. A stored profile that does not read back leaves the key held, to fail where its rebuild meets it. A built key's checks have the waivers applied as it is judged too, through `fryer.validate.rejudge.waive`, by `fryer.run.judge.judge_key`, so content built again as it was waived, in another space or after its version was lost, is released as it is built and its `waivers` rows recorded. A `Judgement` now holds the waivers that excuse its failed checks, none for a download, and a check one excuses does not hold the key, so a hold's alert lists only the checks still failing. `fryer status` lists the same: the reader's `Exported` now carries the export's `waivers` rows, and a held key's failed checks leave out any a `waivers` row of the same run, key, content, check and measurement excuses. `fryer plan` does not judge held keys again, so it shows a key a waiver will release as failed until a run has.
- Settled in step 5.9: an example's corrupted variants sit beside its fixture, each a whole raw file in `corrupted/`, named by the variant, such as `corrupted/a_negative_price.csv`, and listed in `corrupted.toml`, one `[[variants]]` table each, with its `name`, the fixture `key` it corrupts and what must catch it: `caught_by`, the checks that must fail, each a `validator` and the `column_name` it judges, left out for a check of the whole table or of a raw file, or `build_error`, text the build's error must contain, one or the other. One test in `tests/examples/test_corrupted.py` judges every variant of every example as a run judges a new download of its key: the raw validators the declaration attaches, through `judge_download`, against the key's fixture as what readers see now, so a stub is caught by its size; then, if none failed, the config-driven build; then, if it built, the validators `table_validators` attaches, with no baseline, at a fixed time after every fixture key. It fails unless the checks that failed are exactly those listed, so a validator that stops catching its defect fails CI, and so does one that starts failing where it should not; a fixture key itself must pass every check, so what a variant fails is its defect. Adding a dataset's variants is data alone: every example must have them, each listed variant its file and each file its entry, and no other fixture key may share more of a variant's lines than the key it names, so a variant is judged against the fixture it was made from. A defect the build refuses is a variant too, since the build's strictness is what catches it, an unknown code for one: a lenient map would make it a null that `allowed_values` allows. Land Registry's price gets the absolute bound the plan's own example declares for it, `bounds = { median = [20_000, 2_000_000] }`, so a shifted distribution is caught; bounds are outside the config hash, so no content hash moves. Land Registry has nineteen, each one small change to a fixture key: an HTML error page, an empty download, one cut to two rows, one cut off in a row, a row with an extra field and a name in Latin-1 for the raw validators; an unknown property type, the 31st of November and a price written with a comma for the build; and for the built key a transaction id used twice and one left empty, a price left empty and one below zero, every price in pence, a hundred times over, which the median bound catches, a sale with no date, one in the future, a year missing June and one missing January, and a postcode without its space. Not settled here, and left for the owners, as no configured validator catches them yet: one absurd price, which moves no median, since price has no maximum bound and the plan gives none to declare; and a sale dated just outside its key's year, such as in the December before, which leaves no month missing, since no validator judges a date against its key.
- Settled in step 9.2: the reconciliation validators are in `fryer.validate.reconciliation`, and judge a derived key against what its build read. `Subject` gains `inputs`, a table per asset it reads, as the build is given them, each the upstream keys the key reads under its mapping; a key the config-driven build makes from raw has none, `NO_INPUTS`, so the runner gives that until derived builds come (step 9.1), which is to give a key the same inputs to build and to judge by. The output schemas in `schemas/` list the new names. This adds to the 2.6 contract and changes nothing in it. Five names join `ValidatorName`, each taking the inputs it judges by asset name: `rows_not_multiplied` takes the `driving` input and fails a key with more rows than it, as a join to a lookup holding a key twice gives; it measures the key's row count. `rows_not_lost` takes the `driving` input and a `max_loss`, a share from 0 to 1, both included, and fails a key short of the input's rows by more than that share, as an inner join drops what the lookup lacks; it measures the share lost, 0 for more rows or an empty input. `lookup_key_unique` takes the `lookup` input and its join `columns`, and counts the rows of the lookup whose key another row has, as `primary_key_unique` counts a key's, by the same query, leaving out a row with a null in its key, which a join never matches and so cannot multiply anything, so the cause of a multiplied join is found even where an aggregate hides the extra rows. `total_conserved` takes a `column` of the key, a `base` input and its `base_column`, and `rows_conserved` a `column` and a `base`, whose rows it counts; each fails a key whose column's total is not within `max_change` of the base's, a `share` or an `amount` as `change` says, as drift judges, so an aggregate sums back to its base table, and a count per area to the sales it counts, which a join that multiplied or dropped rows before the count would not. Totals are of whole-number columns alone, summed as 128-bit integers, which no column's values or count of rows can overflow, so they are exact and measured the same whatever order the threads add them in, as a waiver needs; a total of floats, whose last digits would vary from run to run, waits for a need, as does conserving a total within each group rather than over the whole key. An input the key does not read, or a column it lacks, or a total of a column not of whole numbers, is measured as nothing and fails, a config fix no waiver releases. Each reads the rows of the key or its inputs, which a stored judgement does not keep, so `READS` has them as data: re-judging (step 5.8) leaves their stored checks standing, and a key held by one is released by a waiver of its check, as any other. No declaration attaches them yet: they take parameters, so they wait, as `quantile` does, for validators declared with their parameters, which a derived asset's declaration (step 9.1) needs.

**Validators are tested like any other code.** Each has unit tests, and each example dataset has corrupted variants (a duplicated key, a shifted mean, a future date) that the configured validators must catch. A validator that stops catching its defect fails CI.

### Promotion: telling real changes from id changes

A change to a shared cleaning utility changes the data id of every asset that uses it, usually without changing any data. Promotion proves which case applies and never copies data to do it.

**In the pull request:**

1. Unit tests run.
2. Every example dataset is built and its content hash compared with the golden hash committed in the repo.
3. `fryer plan --against main` reports which production assets get a new data id.
4. If a golden hash changed, the author must update it in the same pull request. That diff is the reviewable declaration: "this change alters the data of assets X and Y".

Settled in step 7.2: steps 2 and 4 run in the Check job, whose offline tests already gate every pull request, so no job is added. Every dataset under `datasets/` must have an example, and every example must fetch. Each example's `golden.toml` must be, byte for byte, the file `uv run python -m tests.examples.regenerate` writes, which three tests already require between them, so no whole-file test is added to report a failure twice: each fixture key builds through the config-driven build into a `DiskStore` to its golden hash, the golden lists exactly the fixture's keys in their order, and its text is the text that command writes. So a change of output, a key added or dropped, or a golden edited by hand fails CI until that one command is run and its diff committed, and each failure names the file and the command. The diff to a `golden.toml` is the declaration that the hold-or-promote decision of step 7.3 is to read.

**On the server, for each asset with stale keys:**

1. Rebuild the stale keys from the same inputs. They are stored as unpublished objects; what readers see is untouched.
2. Compare content hashes, key by key.
3. Decide:

| Rebuilt content vs current | Change declared in goldens? | Outcome |
|---|---|---|
| Identical | Either | **Alias.** The new data id is recorded against the existing object. The snapshot does not change, nothing is written, downstream is untouched. |
| Different | Yes | **Promote.** The asset's new keys are published together once all of them are rebuilt. Downstream keys become stale and go through the same process. |
| Different | No | **Hold and alert.** The examples missed a behaviour. Readers keep the current version until someone adds an example that covers it and declares the change. |

**An asset moves as a whole.** When any key of an asset differs, none of its new keys is published until every one has been rebuilt, even if that takes several nights of budget. Readers never see an asset that is part old logic and part new.

Settled in step 7.1, in `fryer.run.awaiting`, `fryer.run.comparison`, `fryer.run.budget` and `fryer.run.runner`: a run now works the stale keys it left for promotion, and the failed keys readers see something under once their backoff has passed, as rebuilds to compare, not to publish. `awaiting()`, as pure as the planner, finds the keys that wait for promotion: a table key readers see something under that is stale or failed and not refreshed by new data alone (step 6.4), a change of logic; one rebuilt by an earlier run and recorded pending under the data id it has now, to other content than readers see; and, carried down the graph in expected order, every key readers see that reads one of these, which is left as readers see it, `...; left as readers see it, as it reads example.sales 2024, which waits for promotion`, as built now it would read what promotion is about to replace and only be built again, or come out as readers see it and cost a place in the budget every night for nothing. A key readers see nothing under, of an asset readers see any key of as built by other code, config or environment than now (`logic_changed()` in `fryer.run.logic`), is withheld: built now, with the new logic, but like the rebuilds given no pointer, `...; built unpublished, as its asset's logic changed, to be published with the rest of it`, so readers never see the asset part old logic and part new, and promotion publishes it with the rest; a waiver releasing one leaves it unpublished too. Raw is no logic of an asset's, so its new raw is published. Any other key readers see nothing under that reads one is built from what readers see of it and published, as before. `budgeted()` takes what `awaiting()` found, and the cut treats a rebuild like any worked key: estimated, cut to the budget newest first, after its backoff if its last attempt failed, and taken with what it waits for, its asset moving as a whole as step 6.2 settles; the `Plan` says which of the keys taken are left unpublished, rebuilt or withheld, and so does each one's reason, `...; rebuilt unpublished, to be compared with what readers see`, so `fryer plan` shows what a run does. The runner builds, profiles and judges such a key as any other, from what readers will see of its inputs once the run publishes, against the profile of what readers see under it as its previous version, the first time a judged key has one, and records its version, inputs, profile, checks and steps as it finishes, `pending` if every check passed and `held` if not; but it gives it no pointer, so no publish names it, and readers see what they saw, during the rebuild and after, whatever else the run publishes. What reads it this run reads what readers see. The next run plans it current, waiting for the rest of its asset, as step 6.1 settles, so it is rebuilt once. Once readers see every key of its asset as built now, as when each came out of its rebuild as readers see it, even the same night it was withheld, nothing is left to move with it: the planner plans it missing, `data id matches a version not published yet, whose asset no longer waits for promotion`, and the run takes up what was built and publishes it, with no build. So a new key and a change of logic that rebuilds to the same content come out the same whether they arrive on one night or two, one run later at most. A run plans against what readers will see once it publishes what it released before planning, so a key a waiver released is planned as readers will see it, not taken up again. For the same reason a key of an asset whose logic changed is never refreshed (step 6.4), not even one rebuilt to what readers see: built now, from new data upstream, it would be new logic beside the old, so it is rebuilt unpublished like the rest of its asset, its new raw published. A held rebuild that a waiver releases (step 5.8b) is recorded pending and still not published, since a waiver excuses checks, not a change of logic; a held key whose content was built by the code readers see is a refresh and is published as before. No table is added to the ledger: a tenth would make every ledger made before unwritable, as the ledger refuses one whose tables differ from the code's, and the comparison is in rows it already keeps. `comparisons()` gives a `Comparison` for each pending version of a key readers see something under, under the data id the key has now, from the versions, inputs, snapshot, those data ids (`current_data_ids()` in `fryer.run.awaiting`) and profiles. A rebuild a later change of code, config or environment superseded is left out, as nothing promotes it; its row stays pending, with no status to retire it, as a tenth status would need the ledger changed and a change undone makes it current again, to be taken up with no rebuild, and the budget no longer counts it as waiting for the rest of its asset. Each comparison gives the run that rebuilt it, its data id, the content hash readers see and the one rebuilt, so `identical()` is whether they are equal; whether it read the same inputs as a version of what readers see, so a difference is of logic alone and not of data that moved since, as when a source's file changed the same night; both row counts, None where no profile is stored; and each column that is added, removed or profiled differently, with its null count and, for a number, its mean. `described()` says it as the promotion report will, `the same content`, or `41 more rows; price: mean up 0.3%; town: 2 more nulls; postcode added`. A rebuild to the same content is current at once, as the planner settles, since a version under its data id holds what readers see, so what reads it is not held back; its row stays pending, and a later publish of the snapshot that holds its content marks it published, which alias (step 7.3) may want told apart. Deciding alias, promote or hold, and publishing an asset as a whole, is step 7.3.

Settled in step 7.3, in `fryer.run.promotion`, `fryer.run.declared`, `fryer.core.golden` and `fryer.run.runner`: a run decides promotion after it judges held keys again and before it plans, so what it publishes is planned against, and what reads a promoted asset is built the same run; a rebuild finished tonight is decided by the next run, one run later at most, as 7.1 settles for a withheld key. `ready()` gives each table asset with a rebuild waiting (a `Comparison` of 7.1, of what readers see as the run begins) whose every key readers see is rebuilt: compared, or already held by a version under the data id it has now. A new key built and passed moves with it; one not built yet, or held, holds nothing back, since readers see nothing of it, and is published as any new key once its asset has moved, so an asset promotes while a new key waits for its waiver, and a waiver given the night of the promotion publishes it with the rest. For Land Registry after the trim of step 4.8 that means: each year rebuilt to the same content, as a year with no padding is, aliases while 2009 waits; but a year the trim changes holds the whole asset, since step 4.8 changed no fixture's rows and so no golden, which leaves the change undeclared until a change to `golden.toml`, such as a synthetic year whose padding the trim removes, declares it. A key a waiver released this run is new data, published already, so no rebuild, and its asset is decided the run after. `decided()` gives a `Promotion`: alias when every key rebuilt came out as readers see it, recording the new data ids against the objects readers already see as `aliased` versions in one transaction with the promote step, so a later publish never marks them published, and publishing nothing itself: its new keys are taken up by the plan as any new key whose asset no longer waits for promotion, under the run's budget, so `fryer plan`, which decides no promotion, shows them as the run works them; promote when some differ and the change is declared, every key that differs and every new key given its pointer in the run's one publish, a manifest swapped in one step, so no snapshot holds the asset part old and part new, the keys that came out the same aliased; hold when some differ undeclared, nothing published or aliased, the versions left pending, so the asset is decided again each run, with no rebuild, until the change is declared or undone. Only a run that asks for every key of an asset decides it, so a backfill of some years decides nothing. `undeclared()` reads the declaration as 7.2 makes it: a change is declared when the asset's `golden.toml` now differs, as a parsed `Golden`, from the golden at the commit of the newest version holding what readers see of each key that differs, the run's recorded `git_sha`; any difference counts, a key added as well as a hash changed, since either is a reviewed diff to that file. A key whose published content was built by today's code, config and environment differs by data alone and needs no declaring. A run is given a `Goldens`: the CLI's `CheckoutGoldens` reads the checkout's file for now and `git show` for a commit, and a commit the checkout does not hold, as after a shallow clone, or a golden that does not read, holds the asset with that as the reason, never promotes it. Each decision is a `promote` step of the whole asset, succeeded or held, the hold's reason in its `error`, such as `2 of 2 keys rebuilt differ from what readers see, and the change is not declared: examples/land_registry.price_paid/golden.toml is unchanged since commit …, which built what readers see; 2024: as many rows; old_new: changed`; a hold stands while the asset's last promote step is held, so a run that finds a held asset no longer waiting, its change undone or changed again, records a skipped one. A standing hold of an asset the graph expects makes the run's outcome held, as a held key does, `fryer status` lists it under `held_assets`, with its reason and run, which adds a field to the status schema, and the keys a promotion publishes are in the run's results as built, once each: a key promoted and built again the same run, from raw that moved since its rebuild, is reported and published as that last build. A promotion is recorded in the one transaction that records the publish, so a run stopped before it publishes records none, and the next decides the asset again; an alias or a hold changes nothing readers see of the keys they see, so is recorded when decided, and an alias's new keys are published as any new key is, through the plan, by that run or a later one. A run killed after a promotion's swap, before the ledger is told, is settled as step 6.6 settles any such publish, and the promote step is recorded with it, as the killed run's and timed as settled: nothing but a promotion publishes a key of new logic beside the old, so an asset that readers saw built by other code, config or environment than now before that publish, and see built as now after it, was promoted by it, and one whose logic changes again before the next run is left unrecorded rather than taken for a promotion. The ledger is unchanged: `aliased` and `promote` were in it from step 2.5.

**How much is rebuilt to prove it** is set per asset in config, because a full rebuild of a very large asset is expensive:

- `verify = "full"`: rebuild every key. The default.
- `verify = "keys:N"`: rebuild N randomly chosen keys; alias the rest if all N are identical.
- `verify = "examples"`: trust the example datasets and alias without rebuilding. For assets too large to rebuild casually.

Anything weaker than `full` is evidence, not proof. `fryer verify` can run the full comparison later in the background.

**Rolling data back.** `fryer rollback <run>` points `current` at an earlier manifest and marks the withdrawn versions as rejected, so the next run does not simply publish them again. The fix then arrives as a pull request.

### Working from very small to very large data

- **Keys are first-class.** Data ids and content hashes are per key, so one new month rebuilds one month, not fifteen years. A small dataset is simply one key, on the same code path.
- **Content hashes compose.** An asset's hash is the hash of its sorted key hashes, so comparing two versions of a huge asset means comparing a short list.
- **Builds are lazy.** Polars lazy queries and DuckDB run out of core; no `build()` may assume the table fits in memory.
- **Downloads are streamed** to disk and hashed on the way, never held in memory as they are today.
- **Aliasing is a pointer.** Promotion and rollback never copy data.

### Shared cleaning and deriving utilities

- Cleaning (null markers, dates, enums, postcodes, column naming) and deriving (joins to geography, aggregation to areas) live in shared, pure utilities instead of being rewritten per dataset as in the old code.
- Utilities are kept in small single-purpose modules. Since the code hash follows what each asset reaches, a change to postcode cleaning touches only the assets that clean postcodes.
- Each utility is usable from config where it is a plain mapping (rename, cast, enum map) and from Python where it is logic.
- **Settled in step 4.2,** in `fryer.clean`: one module per concern, so the code hash of an asset follows only the cleaning it uses. `rename` renames columns, `cast` reads text as a column's dtype, `codes` turns codes into labels, and `table` is the config-driven build, `fryer.clean.table:clean_table`, for a dataset that names no build. It takes the source's columns as text and gives the declared columns, in declared order; each is renamed from its `source_name` when the source calls it something else, then mapped if it has a `map`, else cast to its dtype. A source column missing, one not declared, or one not text, is refused before a row is read, so a source that adds a column is noticed, not silently dropped. Every utility is strict: text that does not read as its dtype, or a code its `map` does not list, fails the build instead of becoming a null. A null stays null. A date or datetime is read with the column's `time_format` in strftime codes, or without one as ISO 8601 in exactly the forms `YYYY-MM-DD` and `YYYY-MM-DDTHH:MM:SS`, so a source that writes fractions of a second, a `Z` or an offset says so in its `time_format`. Polars reads times leniently, skipping spaces, taking a sign and numbers without their zeros, and dropping a date's time and digits past microseconds, so a time is taken only when writing it back with its format, in the offset it was written in, gives the text exactly. A datetime is `Datetime(us, UTC)`. One written with an offset, which its `time_format` declares with `%z` (`+hhmm`) or `%:z` (`+hh:mm`), is unambiguous, so it is converted to UTC; one whose format has no offset is taken as UTC. So a date whose text has a time refuses one that is not midnight, and an offset written in a form its format does not describe, such as `+0100` for `%:z`, or `-00:00`, is refused. Polars keeps no offset once it has read a time, so the text is read again with its offsets skipped as a word, by chrono's `%Z`, and the offset written back is how far that is from the instant. So an offset must end the time or be followed by white space, such as a space or a tab, and the other offset codes, `%::z`, `%:::z` and `%#z`, which polars reads only leniently or cannot write, are refused. So is `%+`, chrono's ISO 8601, whose offset is hidden inside one code; a source that writes it spells it out, as `%Y-%m-%dT%H:%M:%S%:z`. A zone name, `%Z`, is read as UTC when the format has no offset, but refused beside one, since the time written back as the source wrote it has no zone to name. A float too big to hold is refused, not read as infinity; only a spelling of infinity gives one. A flag is read from `true` and `false` only. The utilities give polars expressions, or take and give a LazyFrame, so a Python build uses them as config does and nothing is collected. What stays out of config: anything that is not a fact about one column. Trimming, null markers, postcodes and conditional fixes are logic, and go in further `fryer.clean` modules called from a Python build.
- **Settled in step 4.8,** on the real Land Registry data: a `str` column loses the white space around each value, as padding is never part of a value, and the 2009 file pads 821 postcodes to eight characters. Codes being mapped and text being cast to another dtype are not trimmed, so a padded date or number still fails the build. All 32 years, 1995 to 2026, built to 31,791,593 rows, each year's count the same as its source file's lines; one 2009 row has seven letters for a postcode, which the postcode format check holds until it is waived.

### Testing

Everything is tested, at three levels, all offline:

| Level | What |
|---|---|
| Unit | Every utility, validator and `build()`, as pure functions on small in-memory tables. Property-based tests for cleaning utilities. |
| Example datasets | Each dataset has a tiny synthetic raw fixture committed to the repo. The real pipeline runs on it end to end and the output must match the golden hash and schema. Corrupted variants must be caught. |
| Pipeline behaviour | The runner itself: skip when unchanged, propagate when changed, alias, promote, hold, resume after interruption, build twice and get identical output. |

- A new dataset or utility is not mergeable without its example fixture and tests.
- Fixtures are hand-written in each source's exact format; no real rows are committed. A quirk found in real data is added as a new synthetic row.
- **Settled in step 4.3,** for Land Registry: an example lives in `examples/<asset>/`, its raw fixture one file per key in `raw/`, named by the key, such as `raw/2024.csv`, and its golden hashes in `golden.toml`, one content hash per key, written only by `python -m tests.examples.regenerate`. A test builds each key through the config-driven build into a `DiskStore` and fails when its content hash is not the golden; others require every dataset that fetches to have an example, every fixture key to be one of its asset's keys, its golden to list exactly its fixture's keys, and the example to show every code of every mapped column. A source file with no header row is read by `fryer.clean.headerless:scan_headerless_csv`: its fields are the declared columns by position, each as text, and the path is never read as a pattern. It is for a source that quotes every field, as Land Registry does: a row with more fields than are declared, or fewer, or with an unquoted empty field, fails the build, since polars pads a short row with nulls that nobody wrote. A quoted empty field is a null. That is how the file is read, not a null marker: a source that writes a marker such as `N/A` still cleans it in a Python build, as step 4.2 settles. `fryer.clean.refuse:refuse_rows` is the one way a row is refused inside a lazy query, shared with `cast`. The price paid fixture is two keys, 2013 and 2024, of a handful of invented sales each: ids of the form `{00000000-0000-4000-8000-...}`, postcodes in the area `ZZ`, which does not exist, made-up addresses and prices, every field quoted as the source writes it. It holds every code of property type, old or new, duration, PPD category and record status, category B only from October 2013 when it starts, nulls where the source leaves the postcode, secondary name, street or locality empty, a leap day and both ends of each year, and each key holds only sales of its year. The declaration gains `params.media_type = "text/csv"` for `http_file`, the date's `time_format`, `%Y-%m-%d %H:%M`, since the source writes a midnight time on every date, and the host `prod1.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com` beside the published one, whose url it keeps. Checked against the real source on 2026-12-21, with a HEAD request and the first 2 KB of `pp-2024.csv`: the published url on the `prod` host answers 301 to the same path on `prod1`, which answers 200 as `text/csv` with an ETag and a Last-Modified, so without `prod1` in `hosts` the client would refuse every fetch; the file has LF line endings, quotes every field, has 16 fields in every row and writes a date as `2024-01-15 00:00`. The fixture is LF with every field quoted, which matches. Record status C and D stay in the fixture on purpose, though the sample of the yearly file held only A, since the cleaning must map them.
- **Settled in step 8.6,** for school performance: `dfe.key_stage_4_school_performance` is the DfE's performance tables schools data set, of the key stage 4 performance publication, school by school and by pupil group, fetched by `http_file` from the statistics API's CSV route with the data set version in its query. Each version is a static key, such as `2.0.2`, because a version's file never changes while a new one, a patch included, may add, drop or rename columns: 2.0 had 90, 2.0.2 has 130 and 1.0.3 had 156. So a new version is declared by hand, and its columns checked, until keys are discovered; versions sort as text, so `latest` is right only while no part of one reaches 10. A table declares `header_row = true` when its file names its columns in its first row, and `fryer.clean.headed:scan_headed_csv` then reads them by name, so their order in the file does not matter, every field as text; `fryer.clean.written` holds the rule both readers share, that a field missing from its row, or empty and not quoted, fails the build, and a quoted empty field is a null; a headed file is read by it only where the table declares `quotes_empty_fields = true`, as this one does, since DfT and police crime leave fields empty unquoted. Every measure is kept as text, as the source writes it, since each column holds the markers `c` (held back to protect confidentiality), `u` (low reliability) and `z` (not applicable) among its numbers; reading them as numbers waits for a build that can say which marker it was. The establishment type, breakdown and pupil-group columns are mapped, a version's codes being fixed with it. Checked against the real source on 2026-12-22: no key is needed, `robots.txt` answers 404, the route answers 200 as `text/csv` with no ETag or Last-Modified, gzip-encoded though asked for identity, which httpx decodes, so the raw kept is the CSV itself, about 76 MB for 2.0.2. It ignores a range request, answers 404 for a version that does not exist, and names the version it served in `content-disposition`. The file is UTF-8 with no byte order mark and CRLF line endings, quotes a field only where it holds a comma (2.0 quoted every field), and writes no field empty. Version 2.0.2 holds the academic years 2023/24 to 2025/26, 137,975 rows, unique by year, school URN, breakdown topic and breakdown, and builds with this declaration. The fixture is invented in that form: URNs above 999000, local authority codes past the last one given, schools named Example School, every code of every mapped column and each marker.
- Live-source tests stay behind the existing `integration` marker and never gate a merge.
- The machine setup has its own tests; see Testing the machine setup.

**CI jobs:**

| Job | What it runs | Blocks merge |
|---|---|---|
| Check | ruff, ty, unit tests, ansible-lint, shellcheck | Yes |
| Examples | The pipeline on every example dataset, golden hashes, corrupted variants, the build-twice check, every console page headless | Yes |
| Plan report | `fryer plan --against main`, posted on the pull request | No, informational |
| Machine | The clean-machine, behaviour, upgrade and refusal tests in a virtual machine (see Testing the machine setup) | Yes, when `machine-setup/` changes; also weekly |
| Python 3.15 | The Check and Examples jobs on 3.15 | No, until the flip |
| Image | Builds the Docker image and pushes it, tagged with the commit | Runs on every merge to `main` |

### Analysis

**Analysis** is done in marimo notebooks, which are plain `.py` files and diff cleanly.

- A notebook reads with `read(asset="asset")`, imported from `fryer.read`, never a path. It is not `fryer.read()` on the package itself, because the code hash follows every parent package of what a build reaches, so anything `fryer/__init__.py` imported would be hashed into every data id (step 3.6).
- For reproducible analysis it pins the snapshot it read: `read(asset="asset", at=run_id)`. An exported report records that run id.
- People and agents work in their personal or the shared space, reading production data read-only.
- A notebook worth keeping becomes a dashboard or a report asset through a pull request.
- The four old Jupyter notebooks went with the old code. The analysis worth keeping is written again in marimo, with the old notebooks in git history as the reference.

### The console: everything visible through a UI

One web console on the tailnet shows everything the pipeline knows, alongside the dashboards of the data itself. It is a long-running service, separate from the pipeline, built with marimo.

**It has no state of its own.** It reads three read-only things: the declarations in the repo, the ledger export, and the data through `fryer.read`. Two consequences:

- It can be pointed at any space. `fryer ui` on a laptop shows the example datasets; in a personal space it shows that space.
- It can be rebuilt in another framework without touching the pipeline.

**The data graph is the centre of it.** Every piece of data is shown as its name and its hash, for example `land_registry.price_paid · 3fa9c1e27b40`, with its dependencies drawn as edges.

| Level | A node is | Hash shown | An edge means |
|---|---|---|---|
| Asset graph | One asset | The asset's content hash (the hash of its key hashes) | Declared to read from |
| Key graph | One key of an asset | The content hash of its object | Was built from exactly this input hash |
| Raw | One fetched file | The SHA-256 of its bytes | Came from this source, at this time |

- **Colour is state:** current, stale, held, failed, unavailable, or behind its inputs.
- **Selecting a node** highlights everything upstream and downstream of it; clicking opens its page.
- **Filters:** by dataset, state, licence, or "changed since run X".
- **As of any run.** A snapshot selector redraws the graph as it was, and comparing two runs marks every node whose hash changed.
- **Hash lookup.** Paste any hash (content hash, data id, raw SHA-256, git SHA or run id) and the console says what it is: which asset and key, which runs built and published it, what it was built from and what was built from it.
- Hashes are shown shortened, with the full value one click away.

**Pages:**

| Page | Shows |
|---|---|
| Home | Health at a glance: last run, held keys, freshness, deployed commit against `main`, disk, backups, heartbeat |
| Data graph | As above |
| Asset | Description, licence, schema and column kinds, a grid of keys by state, version history, validators and their results, the profile over time, lineage |
| Version | Everything about one object: content hash, data id and its four parts, which part changed since the previous version, git SHA, image digest, input hashes, the run; a diff against any other version |
| Explore | Any asset at any snapshot: filter, group, chart, map, page through rows, download a capped extract |
| Runs | History, a timeline per run, durations and sizes, plan against actual, logs with filtering, errors |
| Plan | What the next run would do and why; the backlog and how many nights it needs |
| Validation | Held keys, measured against expected, the profile comparison, the waiver entry; waiver history |
| Promotion | Per asset: alias, promote or hold; the change report; a row-level diff by primary key on demand |
| Sources | Per source: last probe, last change, fetch history, sizes, freshness, licence |
| Machine | `fryer doctor` results, disk by space and by asset, quotas, backups, deploy history |
| Dashboards | The subject dashboards: prices, crime, schools and so on |

- **Generated where possible.** The Asset, Version and Explore pages exist for every asset automatically, built from its declaration. Column kinds choose the controls: a date gets a range, an enum a multi-select, a postcode or coordinate a map, money a histogram.
- **Each phase ships its page.** The page for a feature is part of the phase that builds the feature, so the console grows with the pipeline.

**Read-only first, with actions as links.** At first the console never changes production: its service account cannot write to the store and has no outbound network. Where an action exists, the page shows the exact command, or opens a pre-filled pull request on GitHub (for a waiver, say).

**Actions later, through one narrow door.** In phase 14 the console gains buttons for admins. The design keeps that from becoming a second way to change production:

- **Same vocabulary.** A button can do only what an admin can already do from the shell: start one of the fixed systemd units (run, backfill, rollback, restore, pause or resume deploys). Nothing new becomes possible from a browser.
- **The console still cannot write.** A button files a request. A small root-owned service checks that the action is on the list, the parameters are valid and the requester is an admin, then starts the unit.
- **Who is asking comes from Tailscale.** The console listens only on the machine itself, behind Tailscale's own proxy, which states the identity of each caller. No login system is built, and the identity cannot be forged from another device.
- **Preview before acting.** Every button first shows the plan it would run ("this rebuilds 132 keys of 3 assets") and asks for confirmation.
- **Everything is recorded.** Each request goes in the ledger: who, what, when and the result.
- **Code and config stay pull requests.** Waivers, thresholds and anything else in the repo still go through review, because `main` is production.

Actions arrive lowest risk first: pause and resume deploys, run now, backfill, and rollback last.

What is done from the start so this needs no rework:

- Every `fryer` command has JSON output and a dry run, so a button calls exactly what the page already displays.
- The console sits behind Tailscale's proxy from day one and shows who is signed in, even while it is read-only.
- The fixed list of admin units is defined in the machine setup phase.

**Handling large data.** The rules that keep it fast from a thousand rows to hundreds of millions:

- **The browser never receives a table.** Every filter, zoom and page turn is a query that DuckDB runs on the server over the Parquet objects. The browser gets aggregates, bins or one page of rows.
- **Common views are assets.** Purpose-built aggregate tables are declared in the DAG like any other derived data, so the usual dashboard query reads a small table.
- **Files are laid out to be skipped.** Objects are per key and sorted on declared columns, so a filter on date or area reads a fraction of the data.
- **Results are cached by snapshot and query.** A snapshot never changes, so a cached result is never wrong.
- **Maps aggregate when zoomed out** (to areas or hexagons, on generalised boundaries) and show individual points only when zoomed in.
- **Each session has a memory cap.** A query that would exceed it is refused with a message.
- **Filter state lives in the URL,** so any view can be bookmarked or sent to someone.
- **Every page shows its version:** the snapshot, run date and freshness of what it displays, and the source's licence and attribution.

**Shared components.** Pages are assembled from a small set of tested building blocks in `fryer.ui`, so they look and behave alike:

| Need | Component | State |
|---|---|---|
| Pages, routing, URL state | marimo: several apps under one address, query parameters | Documented features |
| Cross-filtered charts on large data | Mosaic, which turns each interaction into a DuckDB query | Active; to be proved inside a marimo app |
| Ordinary charts | plotly | In the repo already |
| Large tables | marimo's table over a DuckDB relation, paged | Filtering on DuckDB relations had gaps reported in 2025; to be proved |
| Maps | lonboard (deck.gl) | Active; to be proved inside a marimo app |
| The graph | An interactive graph through marimo's support for custom widgets; a Mermaid diagram as the fallback | Component to be chosen |

A short spike in phase 4 proves the unproved rows on a real-sized dataset (the full price paid data). If marimo cannot carry the console, the fallback is Dash, which has a mature data grid and graph component; because the console only reads, that swap would not touch the pipeline.

Settled in step 4.6, by a spike kept out of the repo, in a throwaway environment of marimo 0.26.1, mosaic-widget 0.34.3, lonboard 0.17.0 and DuckDB 1.5.6 on Python 3.14, run on a personal space's price paid table: its 31 published years, 31,166,210 rows in 0.96 GiB of Parquet (2009 is held by the postcode format check, so not read), on 12 cores with the files in the page cache. marimo is a go for the console. The large table, the cross-filter and the map are proved on the kernel side; their browser side is still to be seen: Decided on review: GO for marimo, with the stack above; the browser side is shown by step 4.7's headless page test, and marimo, mosaic-widget and lonboard come in as dependencies with 4.7, each asked for then. The map takes its postcode locations from the ONS Postcode Directory (step 8.2), which has latitude, longitude and the area codes, joined to the price paid data on postcode; Code-Point Open's grid references would need a new dependency to convert.

- **Large table:** `mo.ui.table.lazy` over a DuckDB relation on the Parquet objects. Driven through the table's own backend calls, as the browser makes them, every page, sort, filter (equals, in, between, from a date, contains) and text search gave only matching rows. A page anywhere in the table takes under 0.1 s, a sort 0.4 to 1.0 s, a filter under 0.15 s, a column's top values 3 s, and a search matching nothing scans every row in 3.4 s, or 5.7 s on 4 threads. The kernel peaks at 0.5 GB, or 0.75 GB with DuckDB held to 2 GB and 4 threads. Over a polars LazyFrame the answers are the same, but a sort collects the table and the kernel reaches 14.6 GB; over a collected frame, 30 GB. So the console's tables are DuckDB relations. A lazy table counts no rows, so a page that shows a count asks DuckDB for it. A filter condition the table does not take for a column's type, such as `==` on text where it wants `equals`, is dropped with only a warning and the rows come back unfiltered, so the console never hands the table filters of its own making.
- **Cross-filter:** Mosaic's kernel half, `MosaicWidget`, in `mo.ui.anywidget`, on the same DuckDB connection. The SQL its browser half sends for a price histogram, a monthly series and bars by property type, fed through its own message handler: a first render 0.02 to 0.34 s a view, a brush move that scans the table again 0.01 to 0.14 s, the pre-aggregated index a brush builds 0.3 to 0.8 s, and each brush move on that index under 0.01 s, each with under 11 KiB of Arrow back and the kernel under 0.75 GB. Mosaic writes its indexes as tables, so its connection is in memory, and the store is only read.
- **Map:** lonboard, in anywidget. No dataset gives a postcode a place yet, so the points were synthetic. One point per postcode, 1,338,253, builds in 1.2 s and sends about 33 MiB to the browser; one per sale, 704 MiB, which no page sends. The median price per postcode takes the kernel 3.3 s and 3.9 GB, so it is an aggregate asset the pipeline builds, not a console query. A polygon layer takes the store's WKB geometry as it is, tagged `geoarrow.wkb`. The map needs a postcode lookup giving each postcode, live or terminated since 1995, a latitude and longitude and its local authority and region codes, such as the ONS Postcode Directory under the OGL: price paid names a district rather than coding it, so ONS regions draw a choropleth only once each sale carries a region code. The basemap's tiles come from CARTO to the browser, so a browser offline gets the points on no basemap.
- **Graph:** `mo.mermaid` draws the data graph from `load_graph`, and a custom anywidget of about 30 lines of JavaScript, loading nothing, draws it as SVG and gives the clicked asset back as its value. Step 4.7 picks one.
- **Headless:** the whole notebook, all four together, runs as a script in 7 s at 3.6 GB, most of it the per-postcode median, and `marimo export html` writes it in 8.4 s, 8 MB with a small map, of which the lonboard and Mosaic bundles are 5.9 and 1.9 MB, and 41 MB with every postcode. An export has no kernel, so its Mosaic views stay empty; and it holds the table's first page, so a static report is an asset with an access class like any other.
- **Not seen:** the browser half, since the spike started no server: a page drawing, a brush, a click on the map or the graph. That half is still to be tested. marimo serves each viewer a kernel of its own, so the console's memory limit is set by its viewers as much as its pages.

**Tested like everything else.** Every page runs headless against the example datasets in CI, so a schema change that breaks one fails the pull request.

Static reports (an exported HTML page per run) remain possible as ordinary assets; the console is for interactive use.

## Operating it

### Spaces and permissions

The rule: production data is read-only to every person and agent, and everyone has somewhere of their own to write.

**Four spaces, each a directory tree with the same layout:**

| Space | Purpose | Who can read | Who can write |
|---|---|---|---|
| `prod` | The real data that the console and analysis read | Everyone | Only the `fryer-prod` service account |
| `test` | Each new commit on `main` is tried here against real inputs before production switches to it | Everyone | Only the `fryer-test` service account |
| `shared` | Analysis and trial derivations that several people work on | Everyone | Every user |
| `personal/<user>` | One user's own analysis and experiments | That user | That user |

Agents run as ordinary users, so they get exactly the same access as people.

**Read and write locations are separate settings:**

- `FRYER_ENV`: `prod`, `test` or `dev` (`dev` covers both the shared and personal spaces).
- `FRYER_PATH_WRITE`: the one place this process writes.
- `FRYER_PATH_READ`: an ordered list of places to look for existing assets.

An asset is looked up in the write location first, then in each read location in order. Settled in step 3.6: the lookup is key by key, so a key built in the write location shadows the same key in every read location, and the keys it has not built still come from the read locations. A read pinned to a run is exactly the snapshot that run published, in whichever location holds it, with nothing shadowing it, so it gives the same rows however the other locations change. A location that does not exist holds nothing; one that cannot be read is an error, not skipped. That one rule covers every case:

| Who | Reads, in order | Writes | Effect |
|---|---|---|---|
| Scheduled pipeline | prod | prod | Normal run |
| New commit being tried | prod | test | New code builds from production raw without re-downloading and without touching production |
| User or agent, own work | shared, prod | personal | Try a new derivation on real upstream data; nobody else is affected |
| User or agent, joint work | prod | shared | Build something for colleagues to read and build on |
| CI and unit tests | temp directory | temp directory | Hermetic; no access to the server at all |
| Console | prod | none | Read-only |

**What the shared and personal spaces are not:**

- They are not a route into production. Nothing is ever copied from them into prod. Work that should become production data becomes a pull request, is tried in test, and is then built in prod by the service account from merged code.
- They do not require a clean git tree. The ledger there records that an asset was built from uncommitted code, so it is traceable but not claimed to be reproducible.
- They are not unlimited. Each has a disk quota, so an experiment cannot fill the disk that production writes to.

**Enforcement is by the operating system, not by convention:**

- Service accounts (`fryer-prod`, `fryer-test`, `fryer-console`) have no login shell, no password and no sudo.
- The prod tree is owned by `fryer-prod`. The existing `hdd-data-read` group is the group of the `open` class and gives everyone else read access to it. No human or agent account is in a group that can write to prod.
- The shared tree is group-writable by all users, with the group inherited by new files and the sticky bit set, so anyone can add work but only its owner can delete it.
- Each personal tree is owned by, and private to, its user, as the existing scratch directories already are.
- The pipeline container runs as `fryer-prod` with prod mounted read-write. Every other container mounts prod read-only.

**How an admin acts on production.** Nobody gets a shell as a service account. Users with the admin role may start a fixed set of systemd units (run, backfill, rollback, restore, pause or resume deploys) through one sudoers rule. Everything else in production happens through a pull request. The machine's two owners keep full sudo, for the first setup and for emergencies.

**A second guard in code**, in case a path is misconfigured:

- Settings refuse to start if the write location is the prod tree and the process is not `fryer-prod` with `FRYER_ENV=prod`; the same holds for test and `fryer-test`. The user is taken from the process's user id, not `$USER`.
- The test suite refuses to run if any read or write location points at prod or test.
- Code recognises a space by a `.fryer-space` file at its root naming it, written by the machine setup, so no machine path is in the repo. A path inside a space counts as that space, and a marker that cannot be read is an error, not a pass.
- Paths in `FRYER_PATH_WRITE` and `FRYER_PATH_READ` must be absolute; `FRYER_PATH_READ` is separated by `:` like `PATH`.

**Changes needed to the current machine setup:**

- [admin.sh:41](machine-setup/admin.sh#L41) puts admin users in `hdd-data-write`, and every user script adds the user to the `docker` group. Membership of `docker` is equivalent to root, so it bypasses all of the above. People and agents come out of both groups; the services are started by systemd, not by users.
- The single `data` directory becomes `data/prod` and `data/test`. The existing per-user `scratch` directories serve as the personal spaces, and a new `shared` directory is added beside them.

### Setting up a clean machine

The repo must be able to take a machine with a fresh Ubuntu install to a fully working system, and running the setup again must always be safe.

**Two kinds of machine, one command each:**

| Machine | Command | Needs root | Result |
|---|---|---|---|
| Developer or agent workstation | `uv sync && uv run pre-commit install` | No | Python, dependencies, git hooks and the example data. Every check and the whole pipeline on examples can then run. |
| Server | `./bootstrap.sh` | Yes | Everything: users, disk, permissions, services, timers, the console, backups. |

**The server is set up by Ansible**, run on the server against itself. It replaces the five scripts in [machine-setup/](machine-setup/); the guides beside them shrink to the steps that stay manual.

- **`bootstrap.sh`** is the only shell script, about twenty lines. It checks the OS is a supported Ubuntu LTS, installs a pinned uv with its checksum verified, and runs the playbook. A bare machine needs it because Ansible cannot install itself.
- **One playbook**, `machine-setup/site.yml`, with one task file per step. No third-party roles; only the two standard collections for ACLs, mounts and SSH keys.
- **Ansible is a pinned standalone tool**, run through uv, not a dependency of `fryer`. It never enters the data environment hash and does not constrain the project's Python version. Its collections are pinned in a requirements file.

**The steps, in order** (any one can be run alone by its tag):

1. **Packages.** Docker and Tailscale from their apt repositories. No `curl | sh`.
2. **Hardening.** See Security.
3. **Disk.** Mount the data disk named in the machine config.
4. **Accounts.** Service accounts, user accounts with their SSH keys, groups, the admin sudoers rule.
5. **Spaces.** The prod, test, shared and personal trees with ownership, ACLs and quotas.
6. **Deploy.** Pull the image built from the commit being applied, install systemd units and timers, write secrets into systemd credentials, enable the pipeline, console, backup and deploy services.
7. **Verify.** Run `fryer doctor`.

Loading data is then one of two commands:

- **Fresh.** Nothing is copied. The planner sees every key as missing and backfills.
- **Restore.** Raw, manifests and the ledger come back from backup. This is the only way to recover history a source no longer publishes.

**One config file per machine.** `machine-setup/host_vars/<hostname>.yml` holds everything specific to that machine: the data disk and where it mounts, quotas, users with their role, status and SSH public key, backup targets, schedule, and which services run. Today those values are hard-coded: `/media/linkside/hdd` in three scripts, and the network interface `enp11s0` was in the old [monitor.py](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/counter/monitor.py).

**Properties:**

- **Idempotent.** Ansible modules describe a state and change only what differs. Running the playbook twice reports zero changes the second time.
- **Previewable.** `--check --diff` prints what would change and changes nothing. This is how the existing server is brought under the config: its current users, groups and directories are adopted and nothing is recreated.
- **Declarative users.** Adding a user is adding an entry. Setting an entry to disabled locks the account and keeps their personal space. This replaces [admin.sh](machine-setup/admin.sh) and [user.sh](machine-setup/user.sh), which create the next unused name from a list each time they run.
- **Never destructive.** The playbook never removes data or accounts. Teardown is a separate playbook that asks for confirmation; today's [de-setup.sh](machine-setup/de-setup.sh) deletes the data directory and every user not on an allow list.
- **No default passwords.** Accounts are SSH-key only. The user scripts stopped setting a default password in step 1.1a; accounts created before that are checked in the migration rehearsal.
- **Pinned.** The uv, Ansible and Python versions are fixed in the repo, and the image is the one built from the same commit.

**`fryer doctor` is the pipeline's own check of the machine.** It asserts, as the unprivileged service account, that the disk is mounted, each space has the right owner and ACLs, no person is in the `docker` or write groups, the secrets are present, the last backup is recent and there is disk headroom. It runs before every pipeline run, so a machine that has drifted stops the run with a clear message, and as the last step of setup. It reads the same machine config file and is typed and unit-tested like the rest of `fryer`.

**Secrets** cannot be in the repo in the clear, and a new machine needs them:

- They are stored in the repo encrypted with Ansible Vault, which is built in, so there is no extra tool to install. A new machine needs exactly one thing that is not in the repo: the vault password, which is kept in a password manager. Because setup is re-applied unattended, a copy also sits on the server in a file only root can read.
- They cover the email password, the backup credentials and backup encryption passphrase, the Tailscale auth key, the heartbeat monitor address and the container registry token.
- At run time they reach the services as systemd credentials. They are never baked into the image.
- This also guarantees the backup passphrase exists somewhere other than the server. Otherwise the off-site backup is unreadable after the disaster it exists for.

**The setup is tested** as thoroughly as the pipeline; see Testing the machine setup below.

**Upkeep.** Each ansible-core release is maintained for about 18 months, so the pinned version is raised at least once a year. Because Ansible sits outside the data environment hash, that upgrade never touches a data id.

**What the repo cannot do:**

- Install the operating system. The existing [installation guide](machine-setup/ubuntu-installation-guide/README.md) stays.
- Fit, partition or format a disk. The playbook mounts the disk named in the config and never formats.
- Supply the vault password, or approve the machine on the tailnet.
- Be fully tested automatically: joining the tailnet and real hardware are only exercised on a real machine.

### Testing the machine setup

The principle: test what the machine does, not what its config says. A permission is tested by attempting the forbidden thing and requiring it to fail.

**The machine under test is a real virtual machine,** booted from the stock Ubuntu server image with an empty second disk attached. Not a container: mounts, quotas, the firewall, systemd and Docker itself only behave faithfully in a VM. One command does the same thing in CI and on a developer's machine.

| Layer | What it checks | Runs |
|---|---|---|
| Static | `ansible-lint`, a syntax check, shellcheck on `bootstrap.sh`, and every machine config file against its schema | Every pull request |
| `fryer doctor` unit tests | Each check passes on a good state and fails on each kind of broken state | Every pull request |
| Clean machine | `bootstrap.sh` on the bare image; the playbook a second time must report zero changes; `fryer doctor` passes | In the VM, when `machine-setup/` changes; also weekly |
| Behaviour | The list below | In the VM; a safe subset on the real server after every deploy |
| Upgrade | Set up from `main`, then apply the branch on top. It must succeed, report zero changes when repeated, and pass the behaviour tests | In the VM, when `machine-setup/` changes |
| Refusals | The playbook must refuse a config with no admin, an unsupported OS, and a data disk that would need formatting | In the VM |
| Migration rehearsal | A VM prepared the way the server was first set up (default passwords, everyone in `docker`, one data directory), then the new playbook. Users must be adopted, passwords locked, `docker` membership removed and data kept | In the VM, before the real server is touched |
| Recovery drill | A fresh VM restored from a real backup; every rebuilt object must match the restored manifest | Before go-live, then every quarter |

**Behaviour tests** are an ordinary pytest file run on the machine itself, acting as each account in turn:

- An ordinary user cannot create, change or delete anything in prod or test. `fryer-prod` can.
- A user can write in their personal space and in shared, cannot read another user's personal space, and cannot delete another user's file in shared.
- Writing past a quota fails.
- No person is in the `docker` or write groups, and a user cannot start a container.
- A disabled user cannot log in. Password login and root login are refused for everyone.
- An admin can start each unit on the fixed list and nothing else. A non-admin can start none.
- The pipeline unit runs the example datasets end to end as `fryer-prod`.
- The console answers on the machine; its account cannot write to the store or reach the internet.
- A port that should be closed refuses a connection.
- Each secret is readable by its service and by no user.
- A second access class, created for the test, is unreadable to a user outside its group and invisible in the shared console.
- A backup followed by a restore to a local target returns identical files.
- A new commit is deployed; a commit whose try-out fails is not; a deploy waits for a run in progress.

**On the real server** the same ideas run continuously:

- Before every apply, the playbook runs in check mode and the diff is recorded, so every change made to the server can be read afterwards.
- After every apply, `fryer doctor` and the safe subset of the behaviour tests run. The forbidden-write tests use a dedicated unprivileged account, `fryer-probe`, so a failure of the test is itself harmless.
- Before every pipeline run, `fryer doctor` runs again.

**Details:**

- Tests use their own vault with dummy secrets. The real vault is never opened in CI.
- The VM job runs on each Ubuntu LTS release the machine config lists as supported.
- The weekly run catches drift in upstream packages, which is the usual way a working setup breaks without anyone changing it.

**What is still checked by hand,** once per machine: that it has joined the tailnet and the console reports the right identity, and that a test email and a test heartbeat arrive.

### From a change to production

`main` is production. Merging is deploying; there are no release tags and no manual deploy step.

1. **Branch and change.** `uv run pre-commit run --all-files` passes locally.
2. **Pull request.** The CI jobs run. Any change to data is declared by an updated golden hash, and the plan report shows which production assets are affected. The other owner approves.
3. **Merge.** CI builds the image for that commit and pushes it, tagged with the commit.
4. **The server notices.** A deploy timer checks `main` every few minutes. When `main` has moved and its image exists, the server:
   - tries the new commit in the `test` space: `fryer doctor`, the example datasets, and the newest key of each affected asset built from production raw
   - if that fails, stops, alerts, and leaves production on the commit it was already running
   - otherwise waits for the single-writer lock, applies the playbook from that commit, and records the commit it deployed
5. **Run.** The next scheduled production run uses the new code. It rebuilds stale keys and promotion decides, as above.
6. **Undo.** Code is rolled back by reverting on `main`. Data is rolled back with `fryer rollback`.

**What makes "main is production" safe:**

- **GitHub is the door to root.** The playbook runs as root, so whoever can merge can change anything on the server. Every merge therefore needs passing CI and the other owner's approval, with no bypass for administrators, and both owners use two-factor authentication. This also means an agent working with one owner's credentials cannot deploy on its own, because GitHub does not let an author approve their own pull request.
- **The server pulls; nothing pushes to it.** It reads the repo and the registry with read-only credentials. GitHub holds no credentials for the server.
- **Production can be behind `main`.** When a try-out fails, production stays on the last good commit. The status page shows both commits, and an alert says they differ.
- **Never in the middle of a run.** A deploy takes the same lock as a run, so code never changes under a run in progress.
- **No lock-out.** The playbook refuses to apply a config that would leave no enabled admin with an SSH key.
- **A pause switch.** An admin can pause deploys with one command, for when `main` is broken and the fix needs time.
- **The image is identified by its commit.** A commit cannot contain the digest of an image built from it, so the server pulls the image tagged with the commit and records its digest in the ledger. The registry keeps every image the ledger refers to.

### Scheduling, alerts and logs

- A systemd timer starts one full run a day as `fryer-prod`, in the deployed image. If a run is still going when the next is due, the next is skipped.
- Sources that forget quickly are collected more often by a second, light timer. A collection run only fetches and stores raw; building waits for the daily run.
- A second timer checks `main` for a new commit to deploy (see From a change to production).
- Each source's `probe()` decides whether there is work, so release cadences do not need encoding.
- All times are UTC.

**Alerts.** One summary email per run, not one per key, sent through the existing email module.

| Event | Raised by |
|---|---|
| A key failed, or was held by a validator | The run summary, with the waiver entry that would release it |
| An undeclared data change was held | The run summary |
| A source has offered nothing new past its freshness limit | The planner |
| The machine has drifted, disk headroom is low, or the last backup is old | `fryer doctor` |
| A new commit failed its try-out, so production is behind `main` | The deploy timer |
| No run happened at all | The heartbeat monitor |

**The heartbeat monitor** covers the one failure the server cannot report itself. If the power is out, the disk has died or the timer has been disabled, whatever would have sent the alert is the thing that is broken. So every run ends by sending a signal to a service on another machine, and that service emails you when a signal is more than a few hours overdue.

**Logs** are structured, one line per event, written to the systemd journal. A copy of each run's log is kept beside the ledger. This replaces the old code's log file per dataset.

### Backup and recovery

- **What:** raw, manifests and the ledger. Raw becomes irreplaceable the moment a source revises or withdraws a file, and the other two are what make it meaningful. Built objects can always be rebuilt from raw, so backing them up is optional and only saves rebuild time.
- **Where:** twice. A second local disk for fast restores, and an encrypted off-site object store for theft, fire or a fault that takes the machine.
- **How:** incremental, which is cheap because raw and objects never change.
- **When:** backups are switched on before the first production fetch, not after.

**Disaster recovery is the clean-machine setup plus a restore, and it checks itself.** Built objects need not be restored: the planner sees them as missing and rebuilds them from the restored raw data, and each rebuilt object must hash to what the restored manifest says. A successful recovery therefore proves both the backup and the reproducibility of the data. It is drilled in a virtual machine before go-live and then every quarter.

### Security

- SSH is key-only, with no root login.
- The firewall refuses inbound traffic except SSH and the tailnet.
- OS security updates are applied automatically.
- Services run in containers as non-root users with a read-only root filesystem. The console container has no outbound network.
- Each service has memory and CPU limits, so the console or an analysis session cannot starve the pipeline.
- Nothing is installed by piping a download into a shell.
- Dependencies are locked with hashes, and GitHub Actions are pinned by commit.
- `main` is protected, because merging to it changes the server as root (see From a change to production).
- The console listens only on the machine itself, behind Tailscale's proxy. Its later admin actions go through one request service with a fixed list (see The console).

### Other operating rules

- **Disk capacity.** Append-only raw plus snapshots only grow. Usage is tracked, alerts fire before the disk fills, and a run refuses to start without headroom. From the source check, the raw data is in the tens of gigabytes, small against a 4 TB disk.
- **Licences.** Each dataset's licence and required attribution are recorded in its config and shown in the console. Land Registry price paid data carries extra conditions on its address fields.
- **Well-behaved fetching.** A rate limit on each host, which every source is held to, and an identifying user agent, in addition to the streaming and retries already described.
- **The HTTP client,** settled in step 4.1 in `fryer.fetch`: one `HttpClient` per run, the only way fryer reaches the network, on httpx. Every request, `robots.txt` and each redirect hop included, goes only to a host the source declares, checked before it is sent; redirects are followed one hop at a time, at most five, to any declared host (Land Registry's moves from one host to another), never to an undeclared one and never from https to http. `robots.txt` is read once per origin and run, and followed by default under the agent name `chip-shop-fryer`: as RFC 9309 has it, any 4xx, 401 and 403 included, means no rules are published and allows everything (a storage bucket that cannot be listed answers 403 for a file it lacks); an answer that is neither a 2xx nor a 4xx allows nothing; one that stays down fails the fetch. A crawl delay can only slow requests down, and one longer than two minutes gives up on the host for the run instead of waiting. The user agent names the project and what it does, nothing about who runs it or where. There is no per-source rate limit: the run has one interval, applied per host, so requests to one host start at least a second apart across every source that shares it, and every source is held to it. A source that needs to go slower gets a rate field of its own when it comes, and that field can only slow it down, never speed it past the host's limit. A timeout, a broken connection or body, or a 408, 429, 500, 502, 503 or 504 is tried again, four attempts in all, after 5, 10 and 20 seconds, doubling to at most two minutes; a `Retry-After` in seconds lengthens a wait, and one longer than two minutes gives up for the run. Any other answer is final. The timeout, a minute, bounds each connect, read and write, not a whole download, so a large file is not cut off. On top of it, a body, a download's or a `robots.txt`'s, whose average speed since it began falls below 10 kB a second, once it has run longer than a minute, is broken off and tried again like any other transient failure, within the same four attempts: a transfer that trickles but never stops would otherwise outlast every timeout. The speed is measured through the clock as each piece comes off the network, not once httpx has gathered a larger chunk, so a trickle is broken off while it is still running and tests stay instant, and the floor and its grace period sit in the `Policy` with the other numbers. Whatever a server sends, malformed headers and bodies included, ends a failed fetch in a `FetchError`: a body that does not decode, a download's or a `robots.txt`'s, names its url, and any other httpx error that is not transient, such as a redirect to a scheme httpx cannot send, is one too, so a listing or a probe that meets one is a failed probe, not a fault that ends the run. The bytes are asked for as stored (`accept-encoding: identity`) and streamed to a new file a chunk at a time, only after the answer is a 2xx of the media type the source declares; an empty body, an error, or a page of another type is refused, and the file is removed, so an error page is never stored. Waits go through an injected sleep and times through the clock, so tests never sleep. The `http_file` pattern fetches one file per key from the source's url with `{key}` in it, the key quoted whole, and reads one parameter, `media_type`. A download records both the url asked for, which is the source's and the same between runs, and the final url the bytes came from after any redirect, the same as the first where there was none; both go into the ledger's `fetches`.
- **One writer at a time.** A lock guarantees a single run per space. Readers and the console are never blocked by it.
- **Dependency upgrades.** Because the environment is part of every data id, upgrades are batched into one automated pull request a month, so the rebuild-and-compare of everything happens once a month. Security fixes can go sooner.

## Working on the repo

**Agent-friendliness** comes mostly from a fast, hermetic loop:

- `uv sync && uv run pre-commit install` takes a fresh clone to a working state with no root access.
- `uv run pre-commit run --all-files` runs ruff, ty, shellcheck, the lock check and the offline tests in seconds, against the example datasets.
- The whole pipeline runs end to end locally on those examples.
- Every `fryer` command has JSON output.
- A short `AGENTS.md` states the rules, and `CLAUDE.md` imports it, so every agent reads the same thing.
- `fryer new` scaffolds a dataset: the TOML, an example fixture, a golden hash and a test.
- Production cannot be damaged by mistake: an agent is an ordinary user, and the operating system refuses the write.

**Target layout** (illustrative):

```
datasets/         one TOML per dataset or derived asset
examples/         tiny raw fixtures, corrupted variants, golden hashes
waivers.toml      released held keys
src/fryer/
  core/           settings, clock, asset model, DAG, data id
  store/          Store interface, content-addressed store, ledger
  run/            planner, runner, promotion
  fetch/          http_file, http_zip, arcgis_paged
  clean/ derive/  shared pure utilities
  validate/       validators, column kinds, suites, profile
  ui/             shared console components
console/          marimo apps: one per console page
dashboards/       marimo apps: the subject dashboards
notebooks/        marimo analysis notebooks
machine-setup/    bootstrap.sh, site.yml, host_vars/, vault
tests/
```

**Commands:**

| Command | What it does |
|---|---|
| `uv sync && uv run pre-commit install` | Prepare a developer machine |
| `uv run pre-commit run --all-files` | Lint, type-check and test |
| The machine test command, from phase 10 | Set up a throwaway virtual machine and run the machine tests |
| `fryer plan` | Show what a run would do and why; changes nothing |
| `fryer run` | Do the plan within the run budget |
| `fryer backfill` | The same plan, filtered, with a larger budget |
| `fryer status` | Last run, held keys, freshness |
| `fryer ui` | Open the console on the current space |
| `fryer verify <run>` | Rebuild a run from its recorded inputs and compare |
| `fryer rollback <run>` | Return readers to an earlier snapshot |
| `fryer doctor` | Check the machine |
| `fryer docs`, `fryer dag` | Generate the dataset catalogue and the DAG diagram |
| `fryer new` | Scaffold a dataset |

## Tool landscape

Checked between 2026-10-07 and 2026-10-11.

| Tool | State | Plan |
|---|---|---|
| Python 3.15 | 3.15.0 released by 2026-10-11 | Target 3.14 now, non-blocking 3.15 CI job |
| duckdb 1.5.6 | No Python 3.15 wheel on 2026-10-11 or 2026-10-18 | Added in step 3.1, where it is first used; the blocker for 3.15, so flip when it ships |
| polars 2.0.0 | Released 2026-10-06, abi3 wheels | Use, pinned exactly; the core needs neither pandas nor pyarrow |
| uv 0.13.0 | Pinned in `pyproject.toml`, CI and the lock hook since step 1.2 | Pinned exactly; also the build backend |
| ruff 0.17 | In use since step 1.2 | Lints, formats and sorts imports; black and isort are gone |
| ty 0.0.87 | Still beta; first-class pydantic support since July; 0.0.87 was the newest on 2026-10-14 | Replaced mypy in step 1.2, pinned exactly |
| marimo 0.25 | Active | Notebooks and the console |
| mosaic-widget 0.32 | Active (released 2026-10-09) | Cross-filtered charts on large data |
| lonboard 0.17 | Active (released 2026-10-01) | Maps |
| Dash 4.4 | Active; its graph component was last released in 2024 | Fallback for the console if marimo cannot carry it |
| Rill, Evidence | Active code-first BI tools on DuckDB | Not used; a separate toolchain, and they cannot show the graph, runs or ledger |
| Superset 6.1, Metabase | Active BI servers | Not used; dashboards live in the tool's own database, not in code |
| dataframely 3.1 | Active; polars-native, needs polars and numpy | Judges dtypes in the structure validators; chosen in step 5.2 |
| pandera 0.34 | Active, polars backend | The alternative for structure validators |
| ansible-core 2.21 | Owned by Red Hat; published policy of about 18 months' maintenance per release; needs Python 3.12 or later | Machine setup |
| warcio 1.8, feedparser 6.0, trafilatura 2.3 | Active | Web archives, feeds and article text, in phase 15 |
| onnxruntime 1.31, fastembed 0.9 | Active, with Python 3.14 wheels | Candidates for local embedding models in phase 15; torch 2.14 is the heavier alternative |
| DuckDB full-text and vector search extensions | Documented core extensions | Search indexes in phase 15 |
| DuckLake 1.0 | Production-ready since April; snapshots and time travel on local Parquet | Not used now; the store interface keeps it possible later |
| dagster 1.13 | Requires Python `<3.15` | Not used; in-house runner chosen |
| molecule 26.9 | Active; the standard Ansible test runner | Not used; here its job is a short script, and it still needs something else to supply the VM |
| pytest-testinfra 10.2 | Last release March 2025 | Not used; plain pytest run on the machine itself |
| pyinfra 3.10 | Active community project (July 2026), historically one main author; no support policy checked | Not used |
| dlt 1.31 | Requires Python `<3.15` | Not used; sources are plain file downloads |
| DVC 3.67 | Last release March 2026 | Not used; awkward for scheduled, keyed runs |
| pointblank 1.0 | Active; polars directly, DuckDB through ibis | Not used; its reporting overlaps with the profile and status page |
| great-expectations 1.24 | Requires Python `<3.15`, pandas-centred | Not used |

## Phases

Each phase ends with something that runs. Sizes are relative, not estimates of time. The steps inside each phase are in [STEPS.md](STEPS.md).

| # | Phase | Delivers | Done when | Size |
|---|---|---|---|---|
| 1 | Foundations | Steps 1.1 to 1.5: the uv install URL fixed, no default passwords, the guard rails, the old code removed and an empty project started on Python 3.14 with uv, ruff and ty, the tests as a pre-commit hook, uv pinned and checksum-verified, the CI Check job, `AGENTS.md`. | `uv sync && uv run pre-commit install` and `uv run pre-commit run --all-files` pass on a fresh clone. | S |
| 2 | Core model | First the contracts (see Running the phases in parallel). Then settings with read and write locations and the prod guard; clock; asset and config models; DAG validation; expected keys; the data id. | A dataset TOML loads, its keys are listed, and its data id changes when and only when it should. | M |
| 3 | Store | Raw store, content-addressed objects, manifests, ledger, the content-hash method, `fryer.read`. | The `Store` contract tests pass; a key written twice is one object; the build-twice check passes. | M |
| 4 | Walking skeleton | A minimal runner (plan, fetch, build, publish) with Land Registry end to end; its example fixture and golden hash; the first cleaning utilities; `fryer plan`, `run`, `status`; `fryer ui` with the data graph; the console component spike. | `fryer run` on the example publishes a snapshot, and a second run does nothing. Real data builds in a personal space. The graph shows each asset by name and hash. | L |
| 5 | Validation | The validator library, column kinds, suites, the profile, holds, waivers, corrupted-example tests. | Every corrupted variant is held, and a waiver releases one without a rebuild. | L |
| 6 | Planner | All five key states, budgets, backfill, retries, failure containment, upstream-change handling. | An interrupted backfill resumes; a changed raw file rebuilds exactly its descendants. | M |
| 7 | Promotion | Rebuild-and-compare, alias / promote / hold, the whole-asset rule, the plan report, `verify`, `rollback`. | A no-op refactor aliases everything; a declared change promotes; an undeclared one holds. | L |
| 8 | Remaining datasets | The other sources built, including release discovery for the postcode directory and road accident guide, and school performance through the DfE statistics API. | Every dataset has a TOML, an example, a golden hash and validators. | L |
| 9 | Derived data and analysis | The first derived assets; the first analysis notebooks, in marimo. | A derived asset rebuilds when its input changes; a notebook reads a pinned snapshot. | M |
| 10 | Machine setup | `bootstrap.sh`, the playbook, the machine config, spaces and quotas, accounts, vault secrets, hardening, `fryer doctor`, the machine test command and the Machine CI job. | The clean-machine, behaviour, upgrade, refusal and migration tests pass in a VM, and `--check` against the real server shows only intended changes. | L |
| 11 | Deployment | The image, the deploy timer with its try-out in `test`, the run timer, the console as a service with the pages built so far, alerts, the heartbeat monitor, logs, both backups, the recovery drill. | A merge reaches production unattended, a failing commit is refused, a missed run alerts, and a clean machine is recovered from backup. | L |
| 12 | Explore and dashboards | The Explore page and the large-data components, the first subject dashboards and their aggregate assets. | The full price paid data filters interactively in the console on the tailnet. | L |
| 13 | Hardening | Retention, the capacity guard, resource limits, automated dependency batches, the Python 3.15 flip. | A dependency batch goes from merge to production with no manual step. | M |
| 14 | Console actions | The request service, admin identity from Tailscale, and the buttons, lowest risk first. | An admin pauses deploys and starts a backfill from the console; a non-admin cannot; both attempts are in the ledger. | M |
| 15 | Feeds, text and models | Dependent fetches, collected keys with their own intervals, the web archive format, models as assets, recorded service calls, text validators, search indexes, and the news pilot. | A day of news is collected through the day, built once it closes, embedded with a stored model, and searchable in the console. | L |

From phase 4 on, each phase also ships the console page for what it builds: Validation in 5, Plan and Runs in 6, Promotion and Version in 7, Sources in 8, Machine in 10.

### Running the phases in parallel

The phases are not a queue. After a short serial start they split into five tracks. Four join at go-live; the datasets track carries on past it.

```
1 Foundations
└─ 2a Contracts
   ├─ Spine       2b Core model ─┐
   │              3  Store ──────┴─ 4 Skeleton ── 6 Planner ── 7 Promotion ──┐
   ├─ Validation  5a Validator library ────────── 5b Holds and waivers ─────┤
   ├─ Console     component spike ── a page as each feature lands ───────────┼─ 11b Go-live
   ├─ Machine     10 Setup and its tests ── 11a Image, backups, alerts ──────┘
   └─ Datasets                       (after 4)    8  one step per source ──────── continues after go-live
afterwards:  9 Derived data · 12 Explore and dashboards · 13 Hardening · 14 Console actions · 15 Feeds, text and models
```

**Contracts come first, and are what make the rest parallel.** Phase 2 starts by fixing the interfaces every track codes against, as typed models and protocols with tests but no implementation. They are steps 2.2 to 2.7 in [STEPS.md](STEPS.md). The sketch below is the starting proposal, to be settled in those packages:

```python
class FrozenModel(BaseModel, extra="forbid", frozen=True):  # every model's base; settled in step 2.6a

class Clock(Protocol):                        # the one reader of the system time; settled in step 2.8
    def now(self) -> datetime: ...            # UTC; SystemClock in use, FrozenClock in tests
UtcDatetime = Annotated[AwareDatetime, ...]  # every stored or printed time; another offset is refused

class Settings(FrozenModel):                  # FRYER_ENV, FRYER_PATH_WRITE, FRYER_PATH_READ
    env: Env                                  # StrEnum: prod, test, dev; settled in step 2.6b
    path_write: Path | None                   # None for a reader such as the console
    path_read: tuple[Path, ...]               # searched in order, after path_write

SourceFormat, AssetFormat                     # StrEnums: bytes, web_archive, model; table, index
Key = Annotated[str, Field(min_length=1)]     # one key of an asset, "2024"; never empty

class KeyRef(FrozenModel):                    # one key of one asset
    asset: AssetName                          # "land_registry.price_paid"
    key: Key

class Store(Protocol):                        # one per access class of one space; settled in step 2.4
    def put_raw(self, *, source: Path) -> ContentHash: ...                # stored by content, unpublished
    def open_raw(self, *, content: ContentHash) -> AbstractContextManager[BinaryIO]: ...
    def put_table(self, *, table: pl.LazyFrame, primary_key: Sequence[str]) -> ContentHash: ...
    def publish(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None: ...
    def resolve(self, *, asset: AssetName, at: RunId | None = None) -> Mapping[Key, ContentHash]: ...
    def scan(self, *, asset: AssetName, at: RunId | None = None) -> pl.LazyFrame: ...

class Check(FrozenModel):                     # what every validator returns; settled in step 2.6
    validator: ValidatorName                  # an enum, never removed once used
    column_name: str | None                   # None for a check of the whole table
    passed: bool
    measured: str | None                      # text, as the ledger keeps it: measured_text(value=...)
    expected: str                             # the rule as a person reads it

class Subject:                                # what a validator judges: one built key
    asset: AssetName
    key: Key
    data: pl.LazyFrame                        # scanned only by validators that need rows
    profile: Profile
    baseline: Baseline                        # previous: Profile | None, neighbours: tuple[Profile, ...]; changed in steps 5.2 to 5.4
    judged_at: UtcDatetime                    # from the runner's Clock, stored with the run; changed in steps 5.2 to 5.4

class Validator(FrozenModel, ABC):            # one class per validator; its fields are its parameters
    name: ClassVar[ValidatorName]
    def check(self, *, subject: Subject) -> Check: ...

class PlanOutput(FrozenModel):                # what `fryer plan` prints; settled in step 2.7, in fryer.run.output
    planned_at: AwareDatetime
    keys: tuple[PlannedKey, ...]              # every expected key: asset, key, state (KeyState), reason, estimated_bytes

class RunOutput(FrozenModel):                 # what `fryer run` prints
    run: RunRow                               # the ledger's own record of the run
    results: tuple[Built | Held | Failed | Skipped, ...]  # one class per StepOutcome, tagged by outcome

class StatusOutput(FrozenModel):              # what `fryer status` prints
    checked_at: AwareDatetime
    last_run: RunRow | None
    held: tuple[HeldKey, ...]                 # holds that stand now, with the checks that failed and the run
    freshness: tuple[AssetFreshness, ...]     # newest published key of each asset, and when it changed
```

Each command's JSON Schema and one example are committed in `schemas/`, written by `uv run python -m tests.run.regenerate` and checked by the tests, so a change to the output shows as a reviewed diff.

The ledger export is a set of Parquet tables, and is the only thing the console reads besides the data itself. Its columns, their types and which may be null were settled in step 2.5, in `fryer.store.ledger_export`:

| Table | One row per |
|---|---|
| `runs` | Run: id, start, end, git SHA and whether the tree was dirty, image digest, outcome |
| `steps` | Step of a run: action, asset and key where it has them, start, end, bytes written, spend, outcome, error |
| `versions` | Built object under one data id: asset, key, content hash, data id and its four parts, size, status, run |
| `inputs` | Input of a data id: the asset, key and content hash it was built from |
| `fetches` | Raw fetch: asset, key, URL asked for, final URL after any redirect, time, ETag, Last-Modified, hash, size, fetch code hash |
| `snapshot_entries` | Pointer in a snapshot: run, asset, key, content hash |
| `profiles` | Statistic of a column of an object, by content hash; a count of a value also names the value, and a sketch bucket its index |
| `checks` | Validator result for an object in a run: column where it has one, passed, measured, expected |
| `waivers` | Waiver applied to a held key: content hash, validator, measured value, reason |

- Each table is a typed row class, and its Parquet schema is derived from the class: `| None` marks a column that may be null. The runner can record the same rows in the ledger as they happen.
- Each table is one file, `<table>.parquet`. An export is written whole into a new directory, so it never mixes the tables of two runs.
- Times are UTC. A column holding one of a fixed list of values, such as an outcome, is a Python enum in the row and a polars enum in the file, so a value outside the list can be neither built nor written.
- Reading refuses a missing table or column, an unexpected one, or a wrong type, so a console built against an older export fails clearly instead of misreading it.
- `fetches.final_url` was added in step 4.1, after 2.5 settled the export, so that a redirect shows where the bytes really came from while `url` stays the one the config asks for. It is a change to the 2.5 contract, and needs both owners.

After that, a change to a contract needs both owners, because it can break every track at once.

**The tracks:**

| Track | Phases | Can start | Splits further into |
|---|---|---|---|
| Spine | 2b, 3, 4, 6, 7 | After contracts | Core model and store in parallel; the rest in order |
| Validation | 5a, 5b | 5a after contracts; 5b after phase 4 | One step per validator family |
| Datasets | 8 | After phase 4, once the content-hash method is fixed | One step per source, all independent |
| Console | The spike, a page per feature, 12 | After contracts, against a sample ledger export | One step per page |
| Machine | 10, 11a | After phase 1 | Playbook steps, the VM tests, backups |

- **The critical path is the spine:** 1, 2a, 2b and 3, 4, 6, 7, then go-live. Everything else has slack, so the spine gets priority whenever attention is short.
- **How wide it gets:** about five pieces of work at once before phase 4, and about ten after it, most of them datasets and console pages.
- **Phase 15 needs only the planner.** It can start any time after phase 6, alongside the datasets track, if text matters sooner than the remaining tables.
- **The machine track should not be left late.** It is what turns off password login and removes the `docker` group membership on the current server.

**Milestones:**

| Milestone | Phases done | What exists |
|---|---|---|
| Skeleton | 1 to 4 | Land Registry, versioned, on a developer machine, with the graph in the console |
| Safe | 5 to 7 | Validation, the full planner and promotion |
| Live | 10, 11 | Production running on the server, with backups on and the console serving the pages built so far |
| Complete | 8, 9, 12 | Every dataset, derived data, Explore and the subject dashboards |
| Hardened | 13, 14 | Retention, upgrades automated, console actions |
| Broader | 15 | Feeds, text and models, proved on the news pilot |

- **Go live with one dataset.** Land Registry is enough to exercise the whole release path for real. The other datasets then arrive in production one at a time, through the same merge-and-deploy path as any later change.
- **Archive raw for every source from go-live.** A raw asset needs only its fetch config, not its table. History that a source later withdraws cannot be recovered, so collecting starts before the tables are built.

**Rules that keep parallel work from colliding:**

- **No central lists.** Datasets, validators, console pages and commands are discovered from files, so adding one never edits a file someone else is editing. The old code's [data/__init__.py](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/data/__init__.py) and [all.py](https://github.com/bomtall/chip-shop/blob/91a6517e386cb43df439a74e551e4889cee31a72/src/fryer/all.py) listed every module by hand.
- **One step, one branch, one pull request.** A step names what it delivers, the contract it codes against and the test that shows it is done.
- **Dependencies are added up front,** in step 2.1, so `uv.lock` is rarely in conflict while the contracts are written in parallel: polars, pydantic and hypothesis. duckdb waits for step 3.1, so the Python 3.15 job stays green until then. Later additions go in one at a time, in their own pull request.
- **A new shared utility goes in first,** as its own small pull request, before the steps that need it.
- **No golden hash is committed before phase 3 fixes the hash method.** Otherwise every dataset's golden changes each time the method does.
- **Each step ships its own tests and its console page.**

**For agents:** each step in [STEPS.md](STEPS.md) is the brief: its goal, what to look at and its done-when test. One agent takes one step in its own git worktree, and `uv run pre-commit run --all-files` is the gate before a pull request.

**The limit is review, not writing.** Every merge needs the other owner's approval from day one (decision 14), so two people's review time caps how much runs in parallel. Review is kept cheap rather than skipped:

- **Small steps.** One dataset, one validator family or one page per pull request.
- **Evidence in the pull request.** CI posts the plan report and any golden hash that changed, so the reviewer sees what the change does to data without running it.
- **A first pass by an agent.** An automated review runs before the owner looks. It informs the approval; it does not replace it.
- **Work in progress is capped** at what two reviewers can clear. When the queue is full, the spine goes first.

## Starting from scratch

Decided 2026-10-14: the old code is removed, not migrated. Step 1.2 did it.

- **What went.** `src/`, `tests/`, `notebooks/`, the four root scripts (`setup.sh`, `run_tests.sh`, `run_data.sh`, `open-chip-shop.sh`), `requirements.txt`, `TODO.md` and `.env-template`. The project file and the lock were written new: no runtime dependencies, an empty `fryer` package and one test.
- **Where it is.** In git history, last at commit [`91a6517`](https://github.com/bomtall/chip-shop/tree/91a6517e386cb43df439a74e551e4889cee31a72). Each dataset is built new on this design, and its old module is the reference for the source's URLs, column meanings and quirks.
- **Nothing can fetch data until phase 4.** A refresh of the existing data before then needs a checkout of the old commit.
- **Settings.** `FRYER_ENV_PATH_DATA`, `FRYER_ENV_PATH_LOG` and `FRYER_ENV_TODAY` went with the old code. The read and write locations and a real clock arrive in phase 2.
- **Dependencies.** None are carried over. Step 2.1 adds the planned set at once.
- **`machine-setup/` stays** until phase 10 replaces it. It is the record of how the server was first set up, which the migration rehearsal recreates.
- **Existing data on the server** is set aside read-only. It is used once, as a cross-check of row counts against the new builds, and removed by hand afterwards.
- **`counter/monitor` and `counter/email`** went with the rest. Alerts are written new in phase 11.

## Decisions

All settled as of 2026-10-18.

| # | Decision | Choice | Notes |
|---|---|---|---|
| 1 | Orchestrator | In-house runner on systemd | The planner, ledger, promotion and validation are ours whatever executes them. The deciding reason is that one `fryer run` must behave the same in CI, in a personal space and in prod, with no services running. Dagster was the alternative. |
| 2 | Derived store | Content-addressed Parquet with manifests | Built behind a `Store` interface so DuckLake can replace it later. |
| 3 | Existing data | Fetch everything fresh | There is no raw data today. Which sources are reachable is in the source table. |
| 4 | Default proof level for promotion | `verify = "full"` | Relaxed per asset in config only where rebuild time makes it impractical. |
| 5 | Console access | Tailscale only | No login system; the machine is already on the tailnet. |
| 6 | Backup destination | Both a second local disk and an off-site object store | |
| 7 | Scope and co-owner | Go ahead with everything | All work, including `machine-setup/`, is done on a branch and goes to `bomtall/chip-shop` as pull requests. |
| 8 | Statistical validators | All block from the start | Including skew and kurtosis. Genuine outliers are released by a committed waiver. |
| 9 | Provisioning tool | Ansible | Chosen for long-term support: a corporate owner and a published maintenance policy. A single bash script and pyinfra were the alternatives. |
| 10 | Deploying | A timer applies `main`; `main` is production | The guards are listed under From a change to production. |
| 11 | Dependency upgrades | One batch a month | With full verification, each batch rebuilds everything once. |
| 12 | School performance data | The official DfE statistics API | The website disallows automated access, so the old code's approach of sending a browser user agent is not carried over. The API was checked on 2026-10-10: it needs no key and has school-level data sets for key stage 2, key stage 4 and 16 to 18, going back to 2021/22 or 2022/23. Earlier years are a to-do. |
| 13 | Example fixtures | All synthetic | Hand-written in each source's exact format. |
| 14 | Protecting `main` | CI and the other owner's approval on every merge, from day one | With two owners, nothing merges while one is away, including a waiver. Held data stays on its last good version in the meantime. Review time is the cap on parallel work. |
| 15 | Console actions | Read-only first, admin actions in phase 14 | Limited to the units an admin can already start from the shell; see The console. |
| 16 | Models | Local models only, with hosted calls possible later | Applying a model is always its own asset, so switching one to a hosted model changes its config and nothing downstream. See Beyond tables. |
| 17 | Private data | Everything open for now, with private data possible later | Access classes are Unix groups and a level of the store layout from the start. See Beyond tables. |
| 18 | The old code | Removed, not migrated | Decided 2026-10-14 and done in step 1.2. Everything is built new on this design from an empty package, with the old code in git history as the reference. `machine-setup/` is kept until phase 10 replaces it. See Starting from scratch. |
| 19 | A command runner | None for now; pre-commit runs every check | Decided 2026-10-18 in step 1.4. `just` was tried and dropped: its only PyPI package is a third-party rebuild, not the official binary, with no provenance. Reconsidered in phase 10, when the machine tests need a multi-step command, using an official release pinned by checksum. |

Smaller technical choices left to the phase that needs them:

- The content-hash method (phase 3).
- dataframely or pandera for the structure validators (phase 5): dataframely, settled in step 5.2.
- DuckDB's spatial extension or geopandas for building geometry (phase 8): neither, settled in step 8.5; shapes are written as WKB in Python and stored as GeoParquet.

## Open questions

None blocks starting.

1. **Which heartbeat monitor?** It must run somewhere other than the server it watches. Assumed to be a hosted one such as healthchecks.io unless decided otherwise before phase 11; its pricing has not been checked. The alternative is to self-host it on another machine you already run.

**To do, not blocking:**

- School performance data before 2021/22. The API does not have it and the website must not be scraped. Options are a manually downloaded file loaded as raw, or going without the earlier years.

## Needed from people

The three items that gate the first merge are under Start here. The rest, with the phase that needs them:

- [ ] Create the vault password and store it in a password manager both owners can reach. Phase 10.
- [ ] Fit a second disk for the local backup. Phase 11.
- [ ] Open an account with an off-site object store. Phase 11.
- [ ] Choose and set up the heartbeat monitor. Phase 11.
- [ ] Give the server read-only access to the repo and the container registry. Phase 11.

## Risks

| Risk | What limits it |
|---|---|
| The in-house runner grows into a framework | Phases deliver thin working slices; "Not in scope" is held to; the planner is a pure function with its own tests |
| Blocking statistical validators stall the pipeline on genuine outliers | Absolute bounds first; waivers re-judge without a rebuild; the alert contains the waiver entry |
| Proving "nothing changed" is expensive | Per-asset proof level; dependency upgrades in one monthly batch |
| A bad merge reaches the server unattended | CI and a second owner on every merge; each commit is tried in `test` first; production stays on the last good commit; the pause switch |
| The code hash misses a change | It over-approximates by design; dynamic imports and hidden inputs are forbidden in builds; `fryer verify` and the build-twice check catch the rest |
| Floating-point results differ between runs | Integers for money; every float column declares the significant digits it is hashed to (step 3.1). A value that sits on a rounding boundary can still fall either way |
| A source changes its format, moves, or blocks access | Structure validators hold the key; discovery in `probe()`; raw already fetched is never lost |
| The single disk fails before backups exist | Backups go on before the first production fetch |
| New tools misbehave (polars 2.0 is days old, ty is beta) | Exact pins; mypy can be brought back if ty proves unreliable; upgrades go through promotion like any other change. The trial on 2026-10-11 found one upstream break (`convertbng` 2.0, released that day) and nothing else |
| Console actions open a path from a browser to production | Added last; limited to units admins can already start; identity from Tailscale; preview, confirmation and a ledger record for every request |
| GitHub's hosted runners do not guarantee the virtualisation the machine tests need | Recent reports say it works; if it does not, the same machine test command is run on a developer machine before merging, and weekly by hand |
| A source forbids collection, or its text may not be shown | Terms declared per source; `robots.txt` honoured by default; a display flag per asset; the raw is still kept privately where collection is allowed |
| Private data or a hosted model is wanted later and the design has no room | Access classes, the spend budget, declared hosts and models-as-assets are in the contracts from the start, each with one value for now |
| Collecting web pages creates millions of small files | One archive file per key instead of one file per page |
| The console is a lot of UI to build and keep working | Pages are generated from declarations where possible; shared components; every page tested in CI; it only reads, so it can lag or be rebuilt without risk to data |
| The scope is large for two owners | Each phase is usable on its own; phases 1 to 4 already give a correct, versioned Land Registry dataset |

## Sources

- [Python 3.15.0rc3](https://www.python.org/downloads/release/python-3150rc3/)
- [DuckLake 1.0 announcement](https://duckdb.org/2026/04/13/ducklake-10)
- [DuckLake FAQ](https://ducklake.select/faq)
- [ty first-class pydantic support](https://pydevtools.com/blog/ty-ships-first-class-pydantic-support/)
- [ty beta status](https://pydevtools.com/handbook/topics/ty/)
- [dlt 1.17 release notes (DuckLake destination)](https://dlthub.com/docs/release-notes/1.17)
- [Dagster vs Prefect](https://dagster.io/vs/dagster-vs-prefect)
- [Ansible releases and maintenance](https://docs.ansible.com/ansible/devel/reference_appendices/release_and_maintenance.html)
- marimo documentation: [tables](https://docs.marimo.io/api/inputs/table/), [query parameters](https://docs.marimo.io/api/query_params/), [custom widgets](https://docs.marimo.io/api/inputs/anywidget/), [serving several apps](https://docs.marimo.io/guides/deploying/programmatically/)
- Package versions, wheel tags and Python caps came from the PyPI JSON API between 2026-10-07 and 2026-10-11.
- The results under Start here came from installing and running the code in a scratch copy on 2026-10-11.
- The BBC news feed (31 items, a 15-minute refresh hint, no article text, reuse terms stated) was read on 2026-10-12.
- Repository activity for Ansible and pyinfra came from the GitHub API on 2026-10-09.
- Source reachability came from requests to each source on 2026-10-09.
- Virtualisation on GitHub's hosted runners: [community discussion](https://github.com/orgs/community/discussions/8305).
- The school performance site's `robots.txt` and the [DfE statistics API](https://api.education.gov.uk/statistics/v1/publications) were read on 2026-10-10.
