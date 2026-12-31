# Steps

The design is in [PLAN.md](PLAN.md). This file cuts its 15 phases into small steps, each one branch, one review and one pull request.

Like the plan, this file is temporary. A step's row is ticked when it merges, and the file goes when the last one does.

## How a step goes

1. The step is done on its own branch, named `step-<id>-<short-name>`.
2. Once the gate passes, the changes are committed, the branch is pushed and the work stops.
3. A pull request is opened, and you review its diff. The step's "look at" column says where to spend the time.
4. Anything the review finds is fixed on the same branch and pushed again.
5. The other owner approves, or another agent reviews it as [AGENTS.md](AGENTS.md#merging-a-pull-request) allows; CI passes; it merges.
6. The next step starts from the updated `main`.

A step that turns out too big to review in one sitting is split before it is reviewed, not after.

## Where things stand

| Status | Meaning |
|---|---|
| ☐ | Not started |
| ◐ | Changes made, waiting for your review |
| ☑ | Merged |

Current step: **17.1**, the questions as config, next after 17.0. Phases 1 to 3, steps 4.1 to 4.8, 5.1 to 5.10, 5.8b, 6.1 to 6.7, 7.1 to 7.8, 7.8b, 8.1 to 8.7, 8.2b, 8.2c, 8.7b, 9.1 to 9.4, 9.1b, 12.4, 12.5a to 12.5e, 13.1, 13.2, 16.0 to 16.0d, 16.1a to 16.1d, 16.1g, 16.1i to 16.1m, 16.2a to 16.2l, 16.3a to 16.3f, 16.3h to 16.3k, 16.4b, 16.5a to 16.5g, 16.5i to 16.5k and 17.0 are merged.

Steps for phases 1 to 4 are final. Steps for later phases are a first cut: each phase's steps are cut again when the phase before it lands, because what is learnt on the way changes them.

How the steps map to the labels in the plan's parallel diagram: `2a` is steps 2.1 to 2.7 and `2b` is 2.8 to 2.12; `5a` is 5.1 to 5.6 and `5b` is 5.7 to 5.10; `11a` is 11.1 to 11.6 and `11b` is 11.7 to 11.10.

## Phase 1: Foundations

In order. Step 1.2 removes the old code and starts an empty project. There is no step 1.3: its work (ruff alone, ty in place of mypy) became part of 1.2.

| | Id | Step | Look at | Done when |
|---|---|---|---|---|
| ☑ | 1.1 | Add `PLAN.md` and `STEPS.md`. Fix the misspelled uv install URL in `machine-setup/setup.sh` | The one-line URL change. The plan itself, if not already read | Merged |
| ☑ | 1.1a | Stop the user scripts giving a new account a default password. Each script takes an SSH public key instead and refuses to run without one | The new argument; what the scripts refuse; that the account ends with a locked password | Tested in a throwaway container: three refusals create nothing, and a created account has the key and no usable password |
| ☑ | 1.1b | Guard rails: `AGENTS.md` (with `CLAUDE.md` importing it), a pull request template, three more pre-commit hooks, and shared agent permissions in `.claude/settings.json` | The seven rules in `AGENTS.md`; the deny and ask lists | The hooks pass; a commit on `main` is refused locally |
| ☑ | 1.2 | Start from scratch. Remove the old code: `src/`, `tests/`, `notebooks/`, the four root scripts, `requirements.txt`, `TODO.md` and `.env-template`. Start an empty `fryer` package with one test on Python 3.14: a new `pyproject.toml` and lock, uv upgraded and pinned, ruff alone, ty in place of mypy. CI and the hooks call uv directly | `pyproject.toml`: the pins, the build backend, the ruff ignore list. The hook changes in `.pre-commit-config.yaml`. That `machine-setup/` is untouched. The deletions and `uv.lock` are large but mechanical | `ruff check`, `ruff format --check`, `ty check` and the one test pass on 3.14, and every pre-commit hook passes |
| ☑ | 1.4 | The CI Check job and a non-blocking Python 3.15 job, actions pinned by commit. The offline tests become a pre-commit hook, so one command runs every check. uv installed at the pinned version and checked against its release checksum, in CI and in `machine-setup/setup.sh`. No `justfile`: see the plan's decision 19 | The workflow file; the test hook; the uv install lines in `machine-setup/setup.sh` | `uv sync --locked && uv run pre-commit run --all-files` pass on a fresh clone on 3.14 and 3.15, and in CI; a uv download with the wrong checksum is refused |
| ☑ | 1.5 | `AGENTS.md` brought up to date with the new commands, and a shorter `README.md` | That the commands in `AGENTS.md` are the ones that now exist | An agent given only the repo runs the checks without help |

## Phase 2: Core model

2.1 first. Then 2.2 to 2.7, the contracts, can be done in parallel. Then 2.8 to 2.12 in order.

| | Id | Step | Look at | Done when |
|---|---|---|---|---|
| ☑ | 2.1 | The dependencies phases 2 to 4 need, added at once: polars and pydantic, and hypothesis for tests. duckdb waits for 3.1, where it is first used, so the Python 3.15 job stays green until then. Every other package waits for the step that needs it | The list, and that nothing is added "just in case" | The lock resolves and the checks pass on 3.14 and 3.15 |
| ☑ | 2.2 | Settings and the four spaces: `FRYER_ENV`, the write location, the ordered read locations, the prod write guard | The guard's conditions; the environment variable names | The guard and the read order are tested |
| ☑ | 2.3 | The asset declaration schema as pydantic models, with the Land Registry TOML as the first file. Carries the later fields: format, collection interval, reads on a raw asset, access class | Field names, since every dataset will use them; the error messages for a bad file | A valid file loads; each kind of invalid file fails clearly; a news feed declaration loads |
| ☑ | 2.4 | The `Store` interface, its contract tests, and an in-memory fake. The access class is a level of the layout | The six methods; whether anything leaks the layout on disk | The contract tests pass against the fake |
| ☑ | 2.5 | The ledger export schema (nine tables) and a sample export | Column names and types; this is all the console will ever read | The sample loads and matches the schema |
| ☑ | 2.6 | The validator, check and profile types | The validator signature; what a profile holds | One trivial validator passes and fails as it should |
| ☑ | 2.6a | One base for every pydantic model, `FrozenModel`: immutable, and refusing fields it does not know. `Settings` and `KeyRef` gain the refusal they lacked | That no model inherits `BaseModel` directly; the ruff setting naming the new base | Every model refuses a change and an unknown field |
| ☑ | 2.6b | Fixes from a review of the code so far, before 2.7 copies it. `Check` names `column_name` and holds `measured` as text, as the ledger does. Fixed sets become `StrEnum`s; keys are a `Key` type and never empty. Stricter checks: `BaseModel` banned outside `FrozenModel`, two more ty rules, strict pytest with warnings as errors, 100% branch coverage required, JSON and TOML checked. The house rules join `AGENTS.md` | `measured_text`; the enums in `declaration.py` and `settings.py`; the new settings in `pyproject.toml` and `.pre-commit-config.yaml` | Each new check fails on what it is for; the checks pass |
| ☑ | 2.7 | The JSON printed by `plan`, `run` and `status` | Field names; these become the console's and CI's input | Schemas exist, with one golden example each |
| ☑ | 2.8 | The clock: UTC and injectable | That nothing else reads the system time | Tests freeze and advance time |
| ☑ | 2.9 | Discovering declarations from `datasets/` and validating the graph: dependencies exist, no cycles. Privacy flowing downstream is checked once a second access class exists: with `open` alone no graph can break it | The discovery rule (no central list); the error for a cycle | A good graph loads; each kind of bad graph fails clearly |
| ☑ | 2.10 | Expected keys: range, discovered and static; the mappings `same`, `rollup`, `all`, `latest` | Key string formats; the publication lag | Keys for Land Registry and a monthly dataset are listed correctly at a frozen time |
| ☑ | 2.11 | The code hash: AST of the build code and every first-party module it reaches, including code named in config | What is followed and what is not; the test cases | A comment or reformat does not change it; any logic change does; a change in an unused module does not |
| ☑ | 2.12 | The config hash, the environment hash, and the data id built from the four parts | What is left out of the config hash (thresholds, waivers); that column order is kept, because a file without a header row is read by position | The data id changes when and only when it should, part by part |

## Phase 3: Store

3.1 first, because it fixes the hash everything else stores.

| | Id | Step | Look at | Done when |
|---|---|---|---|---|
| ☑ | 3.1 | Add duckdb. Measure the two content-hash candidates on the full price paid data and across two DuckDB versions. Record the choice | The measurements; how floats and nulls are rendered | One method chosen, with its test for stability |
| ☑ | 3.2 | The raw store: stream to a temporary file, hash on the way, move into place; fetch records | That a crash leaves nothing half-written | A file stored twice is one object; an interrupted write leaves no trace |
| ☑ | 3.3 | The object store: write a table, hash, re-read to confirm, move into place | The write-verify-move order; sort order inside the file | A key written twice is one object |
| ☑ | 3.4 | Manifests and `current`: publish, resolve as of a run | The atomic swap | A reader sees all old or all new during a publish |
| ☑ | 3.5 | The ledger database and its Parquet export | The tables against the 2.5 schema; that readers never open the database | The export matches the schema after a write |
| ☑ | 3.6 | `fryer.read`: scanning an asset across the read locations, in order | The lookup rule; that no path is exposed | A key in the write location shadows the same key in a read location |
| ☑ | 3.7 | The real store against the contract tests; the build-twice check | Any contract test that had to change | The contract tests pass; two builds give one hash |

## Phase 4: Walking skeleton

The first point where something runs end to end.

| | Id | Step | Look at | Done when |
|---|---|---|---|---|
| ☑ | 4.1 | The HTTP client: status checked, streamed, retried, rate-limited, identified, `robots.txt` honoured, hosts declared. The `http_file` fetch pattern | Retry and rate-limit defaults; what is refused | Tested against a local server: an error page is never stored |
| ☑ | 4.2 | The first cleaning utilities and the config-driven build: rename, cast, map | One module per concern; what stays out of config | Unit and property tests pass |
| ☑ | 4.3 | Land Registry: its TOML, a synthetic fixture, its golden hash | The column kinds and mappings; that the fixture has no real rows | The fixture builds to the golden hash |
| ☑ | 4.4 | A minimal runner: plan (missing and current only), fetch, build, publish, under the lock | The order of steps; what is saved when | A run on the fixture publishes a snapshot; a second run does nothing |
| ☑ | 4.5 | `fryer plan`, `run` and `status`, with JSON output | Output against the 2.7 schemas | The golden examples match |
| ☑ | 4.6 | The console component spike on the full price paid data: large table, cross-filter, map, graph | The written result: what works in marimo and what does not | A go or no-go for marimo, with evidence |
| ☑ | 4.7 | `fryer ui` and the data graph page: every asset by name and hash | That it reads only the ledger export | The page shows the fixture's graph, headless in CI |
| ☑ | 4.8 | The real Land Registry data built in a personal space | Row counts against the source; time and disk used | All years built; numbers recorded in the pull request |

## Phase 5: Validation

5.1 to 5.6 need only the contracts and can run alongside phases 2 to 4.

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 5.1 | The profile: one streaming pass, sums that combine across keys, quantile sketches | A whole-asset mean equals the mean combined from its keys |
| ☑ | 5.2 | Structure and key validators. Choose dataframely or pandera | Each fails on its corrupted input |
| ☑ | 5.3 | Date, completeness and value validators | Each fails on its corrupted input |
| ☑ | 5.4 | Distribution validators: absolute bounds, then drift against a baseline once enough keys exist | Bounds gate the first keys; drift applies after the minimum |
| ☑ | 5.5 | Column kinds and suites | One word of config attaches the right validators |
| ☑ | 5.6 | Raw validators and quarantine | A bad download is kept but never built from |
| ☑ | 5.7 | Holds in the runner, and the alert text | A failing key is held and its descendants skipped |
| ☑ | 5.8 | Waivers, and re-judging from stored profiles | A waiver releases a held key with no rebuild |
| ☑ | 5.8b | Waivers and re-judging in the runner: load `waivers.toml`, release a waived key, re-judge held keys from stored profiles, record waiver rows | A waived key is published without a rebuild |
| ☑ | 5.9 | Corrupted variants for every example dataset, checked in CI | A validator that stops catching its defect fails CI |
| ☑ | 5.10 | The Validation console page | Held keys show measured against expected and the waiver entry |

## Phase 6: Planner

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 6.1 | The planner as a pure function, with all five key states | Every state is reached in a test |
| ☑ | 6.2 | Ordering and budgets | A plan is cut to its budget, newest first |
| ☑ | 6.3 | Retries, failure containment, exit status | A failed key skips its descendants only |
| ☑ | 6.4 | Detecting upstream change in `probe()` and propagating it | A changed raw file rebuilds exactly its descendants |
| ☑ | 6.5 | `fryer backfill` | A filtered backfill does only what was asked |
| ☑ | 6.6 | Resuming after an interruption | A killed run loses at most one key |
| ☑ | 6.7 | The Plan and Runs console pages | The pages show the next plan and the last runs |

## Phase 7: Promotion

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 7.1 | Rebuilding stale keys as unpublished objects and comparing them | Readers see no change during a rebuild |
| ☑ | 7.2 | Golden hashes checked in CI; a changed golden is the declaration | CI fails when a golden changes without being updated |
| ☑ | 7.3 | Alias, promote or hold; an asset moves as a whole | A no-op refactor aliases; a declared change promotes; an undeclared one holds |
| ☑ | 7.4 | The proof levels: `full`, `keys:N`, `examples` | Each rebuilds what it should |
| ☑ | 7.5 | `fryer plan --against main` and the plan report in CI | The report appears on a pull request |
| ☑ | 7.6 | `fryer verify` | A past run is rebuilt and matches |
| ☑ | 7.7 | `fryer rollback` | A withdrawn version is not published again by the next run |
| ☑ | 7.8 | The Promotion and Version console pages, and hash lookup | Any hash pasted in is explained |
| ☑ | 7.8b | The proof level recorded on each promote step, with a ledger migration for existing spaces | The Promotion page shows the level a decision was made under |

## Phase 8: Remaining datasets

One step per source; all independent once phase 4 is done. Each is built new, with the old module in git history as the reference for the source.

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 8.1 | The `http_zip` pattern and police crime | Fixture builds to its golden hash; validators attached |
| ☑ | 8.2 | ONS postcode directory, with release discovery | A new release is found without a code change |
| ☑ | 8.2b | A column absent before or after a given key, null there, so one asset reads every ONSPD release | Releases with different columns build under one declaration |
| ☑ | 8.2c | The real column ranges of the ONSPD releases before November 2026, read from their headers with small probes, and the listing's start moved back | Each release wanted builds under the one declaration |
| ☑ | 8.3 | OS Code-Point Open | As 8.1 |
| ☑ | 8.4 | DfT road accidents, with data guide discovery | As 8.2 |
| ☑ | 8.5 | The `arcgis_paged` pattern and ONS geography; settle how geometry is built | Geometry round-trips through the store |
| ☑ | 8.6 | School performance through the DfE statistics API | As 8.1 |
| ☑ | 8.7 | The Sources console page | Every source shows its last probe and change |
| ☑ | 8.7b | A probes table in the ledger and its export, one row per key probed, with a migration for existing spaces | The Sources page shows what the latest probe saw |

## Phase 9: Derived data and analysis

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 9.1 | The first derived asset: price paid by area | It rebuilds when either input changes |
| ☑ | 9.1b | Price paid by area built on the real data: its tolerances set from what was measured, Scottish data zones for border sales, and a held key's checks of its rows judged again from its stored rows | Every real year publishes, and a loosened check releases what it held with no rebuild |
| ☑ | 9.2 | Reconciliation validators | A join that multiplies rows is held |
| ☑ | 9.3 | The first analysis notebooks in marimo, written again from the old Jupyter ones in git history where they are worth keeping | Each notebook runs headless |
| ☑ | 9.4 | Notebooks reading a pinned snapshot; a report as an asset | A report records the run it read |

## Phase 10: Machine setup

Independent of phases 2 to 9. Needs only phase 1.

| | Id | Step | Done when |
|---|---|---|---|
| ☐ | 10.1 | One command to boot a throwaway VM and run a trivial playbook in it; the Machine CI job | The VM boots and the job passes locally and in CI |
| ☐ | 10.2 | `bootstrap.sh`, the playbook skeleton, the machine config schema | A second run reports zero changes |
| ☐ | 10.3 | Packages and hardening | Password and root login are refused in the VM |
| ☐ | 10.4 | The data disk | The second virtual disk is mounted; a disk needing formatting is refused |
| ☐ | 10.5 | Accounts: service, users, the admin rule | A config with no admin is refused |
| ☐ | 10.6 | Spaces: trees, ownership, ACLs, quotas, access classes, and the `.fryer-space` marker at each tree's root | The forbidden-write tests pass |
| ☐ | 10.7 | Secrets with Ansible Vault | Each secret is readable by its service only |
| ☐ | 10.8 | `fryer doctor` | Each check fails on its broken state |
| ☐ | 10.9 | The full behaviour test file | Every test in the plan's list passes in the VM |
| ☐ | 10.10 | The upgrade test and the migration rehearsal | Today's server state is adopted safely in the VM |
| ☐ | 10.11 | The real server: check-mode diff reviewed, then applied | Only intended changes; `fryer doctor` passes |
| ☐ | 10.12 | The Machine console page | Doctor results and disk use are shown |

## Phase 11: Deployment

| | Id | Step | Done when |
|---|---|---|---|
| ☐ | 11.1 | The Dockerfile and the Image CI job | An image tagged with the commit is in the registry |
| ☐ | 11.2 | The pipeline unit and its daily timer | The unit runs the examples as `fryer-prod` in the VM |
| ☐ | 11.3 | Logs and the run summary email | One email per run |
| ☐ | 11.4 | The heartbeat | A missed run raises the alarm |
| ☐ | 11.5 | The local backup, with a restore round trip | Restored files are identical |
| ☐ | 11.6 | The off-site backup | As 11.5, from the object store |
| ☐ | 11.7 | The deploy timer: try-out in `test`, lock, apply, record; the pause switch | A good commit deploys; a failing one does not |
| ☐ | 11.8 | The console as a service behind Tailscale | Reachable on the tailnet, showing who is signed in |
| ☐ | 11.9 | The recovery drill | A clean VM is rebuilt from a real backup and its hashes match |
| ☐ | 11.10 | Go-live: Land Registry in production, raw collected for every source | A scheduled run publishes, unattended |

## Phase 12: Explore and dashboards

Decided 2026-12-28: the subject dashboards start now, ahead of phases 10 and 11 and of steps 12.1 to 12.3. Step 12.4 first, then 12.5a to 12.5e as one batch stacked on it, each its own branch, built from the chart components and the published-figure checks 12.4 settles.

| | Id | Step | Done when |
|---|---|---|---|
| ☐ | 12.1 | The large-data components in `fryer.ui` | Each handles the full price paid data |
| ☐ | 12.2 | The Explore page, generated per asset | Any asset can be filtered, charted and paged |
| ☐ | 12.3 | The Asset page completed | Keys by state, history, profile over time |
| ☑ | 12.4 | The first aggregate assets and the first subject dashboard, house prices: sales counted per region and price band, checked against figures the ONS and the government published, and shown with altair charts in the console | The dashboard reads the aggregates, not the base table |
| ☑ | 12.5a | The crime dashboard and its aggregates | As 12.4 |
| ☑ | 12.5b | The road collisions dashboard and its aggregates | As 12.4 |
| ☑ | 12.5c | The schools dashboard and its aggregates | As 12.4 |
| ☑ | 12.5d | The UK economy dashboard and its aggregates | As 12.4 |
| ☑ | 12.5e | The world dashboard and its aggregates | As 12.4 |

## Phase 13: Hardening

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 13.1 | Retention | Unreferenced objects are removed by policy |
| ☑ | 13.2 | The capacity guard | A run refuses to start without headroom |
| ☐ | 13.3 | Resource limits on each service | The console cannot starve a run |
| ☐ | 13.4 | The monthly dependency batch, automated | A batch reaches production with no manual step |
| ☐ | 13.5 | The Python 3.15 flip, once duckdb ships a wheel | The 3.15 job becomes the blocking one |

## Phase 14: Console actions

| | Id | Step | Done when |
|---|---|---|---|
| ☐ | 14.1 | The request service and admin identity from Tailscale | A non-admin's request is refused and recorded |
| ☐ | 14.2 | Pause and resume deploys | Works from the console |
| ☐ | 14.3 | Run now, and backfill, each with its preview | Works from the console |
| ☐ | 14.4 | Rollback | Works from the console, after confirmation |

## Phase 15: Feeds, text and models

Needs only phase 6.

| | Id | Step | Done when |
|---|---|---|---|
| ☐ | 15.1 | Collected keys and the collection timer | A day's key holds many fetches and closes at midnight UTC |
| ☐ | 15.2 | The feed fetch pattern and the news pilot's raw | Feeds are collected through the day |
| ☐ | 15.3 | Dependent fetches, the web archive format, article pages where the terms allow | Pages are fetched from URLs in the feed table, one archive file per key |
| ☐ | 15.4 | Text extraction, text column kinds and validators | Leftover markup and duplicates are caught |
| ☐ | 15.5 | Models as assets; the first local embedding asset | Changing the model file changes the data id |
| ☐ | 15.6 | Search indexes and search in the console | Yesterday's news is searchable by text and by similarity |
| ☐ | 15.7 | The manual inbox | A file dropped in is collected as raw |

## Phase 16: The wider catalogue

Needs phase 8, and phase 15 for the text feeds. Each step reads the publisher's own interface with a new fetch pattern and takes up its rows of `catalogue/`, removing each row as its declaration lands.

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 16.0 | Spreadsheets read: XLSX and ODS through fastexcel, a table found by its declared sheet and header cell, and the `http_spreadsheet` pattern | Tables read from XLSX and ODS fixtures are cleaned as their columns declare, and a renamed sheet, a moved table or an error cell fails loudly |
| ☑ | 16.0b | Spreadsheet tables whose periods are columns, read as a row for each id columns and period: `params.period_columns` of `http_spreadsheet`, the id columns those the table declares and every other header cell a period, read into `period` and `value` | Tables of period columns read from XLSX and ODS fixtures are cleaned as their columns declare, a period added is rows and not a failure, an empty cell has no row, a marker is null, two periods of one name, a period named `period` or `value`, an id column missing, a header of no period and a table of no value fail loudly, and no other build's code hash changes |
| ☑ | 16.0c | Notes in square brackets after a period in a header cell of 16.0b's period columns, as `2015 [r] [Note 5]`, `2016 [p]` or `Q1 2020 [note 3]`, left out of the period, as the owners decided on 2026-12-29, by string methods in `fryer.clean.sheet_periods`; the id columns, named by the declaration, and the `[c]` and `[z]` markers in a cell left as they are | A period header's notes are left out, so `2015 [r] [Note 5]` builds as the year 2015, from XLSX and ODS fixtures, and a header whose brackets are not notes after its period, one of notes alone, and two headers of one period once their notes are left out fail loudly; of every build only `build_spreadsheet`'s code hash moves |
| ☑ | 16.0d | Text cells of a spreadsheet read without the whitespace at their ends, as the owners decided on 2026-12-30 after 16.1c's survey found `Wave 84 ` beside `Wave 85` and a `map` reading `0 - 9 ` with `0 - 9`: in `fryer.clean.sheet_cells`, so every table read from XLSX or ODS is, through `http_spreadsheet`, `ons_dataset` and `govuk_spreadsheet`, and 16.0b's period columns too, key and value cells alike; spaces, tabs, line breaks and the non-breaking space trimmed, and a cell of whitespace alone null, as it was; the four `map` entries written for a code with a space after it dropped or written without it; CSV sources left as step 4.8 has them | Text cells with whitespace of each kind at their ends, in key and value cells, from XLSX and ODS fixtures, build as they would without it, so a code is mapped, a marker made null and a number cast, a cell of whitespace alone is null, and has no row among period columns, and an error written so fails; of every build only `build_spreadsheet`'s code hash moves, and no golden changes |
| ☑ | 16.1a | The ONS time series datasets (`catalogue/uk.csv`, source `ons`), each one wide CSV, through the `ons_time_series` pattern | As 16.1b, a new release being found by its ETag |
| ☑ | 16.1b | Eight of the ONS's real-time indicators, each the workbook its dataset's page links to in its newest edition, found through the page by the `ons_dataset` pattern and read by `http_spreadsheet`'s build: the System Average Price of gas, potential redundancies, UK flights, automotive fuel spending, Revolut's card spending by sector, ship visits to major ports, Rightmove's new listings and energy performance certificates for existing homes | Each taken-up dataset builds from its fixture to its golden hash, and a new release is found without a code change |
| ☑ | 16.1c | Five more real-time indicators through `ons_dataset`, with no new code, each one table of its workbook: the business insights survey's longest-running weighted series, trading status, asked in every wave since the seventh, Direct Debit failure rates by category of bill, Textkernel's new online job adverts by region, region-to-region payment flows and weekly retail footfall by region. The survey's other weighted series, each another sheet of the same workbook, wait for the owners, as 16.1b's other tables do | As 16.1b |
| ☑ | 16.1d | Four price, housing and trade datasets through `ons_dataset`, with no new code: the PPI statistics' index, private rents, the subnational trade time series' full table and dwelling stock by tenure. Three of the seven surveyed are left out for 16.1j, as each needs new code: CPIH contributions by import intensity, for its months written in capitals over a source line, the UK House Price Index, for the marker in each recent month's cell, and international student migration's long tables, on sheets named by number that a release renumbers under the same headers | As 16.1b |
| ☐ | 16.1e | A key per edition, through a listing of the editions a dataset's page links to: price quotes and consumption segment indices, BRES Table 2's revised editions, subnational trade in goods, and deaths registered weekly and monthly, a year each | As 16.1b |
| ☐ | 16.1f | A row of units under a table's header, passed over by a layout parameter: firm-level labour productivity, margins and markups, and business dynamism | As 16.1b |
| ☑ | 16.1g | Wide tables, a column a period, read long through 16.0b's `params.period_columns`, which `fryer.fetch.named_file`'s `WantedTable` now reads, false when left out, said once for `ons_dataset`'s fetch and probe and for `govuk_spreadsheet`'s, so 16.2f needs no new code: housing purchase affordability by UK country and English region, its table of the medians, and by local authority, and private rental affordability by local authority, each a column a financial year. Foreign direct investment, outward and inward, is left out for 16.1k, as each of its wide tables heads every year with its unit, `2016 (£ million)`, which 16.0c leaves in the period | As 16.1b |
| ☐ | 16.1h | The remaining ONS datasets, each once what holds it back is settled: nine labour market tables published only as XLS, which 16.0 refuses (A02 SA, A05 SA, JOBS01, JOBS02, EMP02, EMP03, CC01, UNEM01 SA and HOUR01 SA); twelve laid out as no small change reads, with headers over several rows, a row of codes under a header, tables stacked on a sheet, or survey waves whose questions change (the consumer price inflation tables, the retail sales index, its internet sales and its pounds data, VACS01, VACS02, X09, the national balance sheet estimates, Beyond GDP's headline measures, and public opinions on household finances, working arrangements and well-being and loneliness); the consumer price, retail sales and balance sheet tables among the twelve, and A02 SA and JOBS01 among the nine, repeat series 16.1a holds; three over 20 MB (the industry-to-industry payment flows by SIC2 and by SIC5, and labour demand volumes by occupation); and the System Price of electricity, under Elexon's copyright until its terms are read | As 16.1b |
| ☑ | 16.1i | Requests to `www.ons.gov.uk` two seconds apart, as 16.1b's survey found it answered 429 at one a second and to none of 21 requests at two: an interval for each host that refused the run's, in `fryer.fetch.policy`'s `Policy`, so it holds for every source and pattern that reaches the host; every other host keeps the run's second, and a crawl delay can still only lengthen an interval | Requests to a host the policy slows are spaced by its interval whichever source sends them, those to other hosts by the run's, a crawl delay shorter than the host's interval changes nothing, a longer one lengthens it, a policy that would give a host an interval no longer than the run's, or longer than its longest wait, is refused, and each host it slows is one a declaration declares |
| ☑ | 16.1j | The three ONS datasets 16.1d left out, each let in by a small change to the spreadsheet reader, as three layout parameters: the UK House Price Index's monthly tables, whose recent months carry a marker in their own cell, `Aug 2026 [r]`, `Oct 2026 [p]` or `Sep 2026 [note 5]`, and which write June and July 2023 in full, so no `time_format` reads them, read through `params.period_cells`, a column whose cells are each read as the period they name, less 16.0c's notes and with a month's name as `%b` writes it, and known by `params.title` as their sheets are named by number and four are headed alike; CPIH and CPI contributions by import intensity, whose months are written `2006 JAN`, read by the same, above a source line with no blank row between, which `params.footer` ends the rows at; and international student migration's long tables, on sheets named by number, which February 2026's release numbered otherwise under the same headers, each read only while its sheet's title reads as declared, the years it names passed over. Eighteen tables in all. The House Price Index's tables 3b and 5b are left out for 16.1l, as each writes a month or two as an Excel date among months written as text | As 16.1b, and a sheet's title, the line below its rows and its column of periods read as each source declares |
| ☑ | 16.1k | The two foreign direct investment datasets 16.1g left out, outward and inward, and Defra's structure of the agricultural industry by region, which 16.2f left out, each let in by a small change to 16.0c's reader of a period's header: what stands in round brackets after a period in a header cell, a unit or a footnote, is left out of the period, by string methods, as the owners decided on 2026-12-31, as 16.0c leaves out notes in square brackets, and a source of period columns may say the unit its figures are in, `params.period_unit`, so a period headed in another unit, whose figures would mean something else, fails the build, and one headed in none is read in it. Fourteen tables in all: each FDI workbook's six of a column a year, its flows, positions and earnings by component, tables 1.1 to 1.3, and by area and main country, tables 2.1, 3.1 and 4.1, through `ons_dataset`, each heading every year with its unit, `2016 (£ million)`, and inward 2.1 its last as `2025(£ million)`, ten years kept, each release adding one and dropping the oldest; and Defra's number of holdings and farmed area by English region, from GOV.UK through `govuk_spreadsheet`, whose 2020 is headed `2020(3)` and `2020(2)`, its footnote saying no full census was run. Left out, as each reads with no new code but would make this step too big to review: each FDI workbook's six long tables, 2.2 to 4.3, a column a component or an industry of each area and main country over the last four years | A period header's unit or footnote is left out, so `2016 (£ million)`, `2025(£ million)` and `2020(3)` build as the years 2016, 2025 and 2020, from XLSX and ODS fixtures; a period headed in another unit than its source says, as `2025 (£ billion)`, and round brackets that are not one unit or footnote after the period, fail the build; the fourteen datasets build from their fixtures to their golden hashes; of every build only `build_spreadsheet`'s code hash moves, and `report.price_paid_by_year`'s, which reaches `sheet_layout`, so every table it builds, of period columns or not, rebuilds once, to the same content but 16.2k's museum visits by quarter, whose `(Q4)` after each quarter is left out; and the fetch hash of every `ons_dataset`, `govuk_spreadsheet`, `govuk_attachment` and `newest_month_file` raw asset moves, as each reaches `named_file`, whose `WantedTable` reads the new param, `newest_month_file` through its subclass of `Wanted`, fetching no held key again |
| ☑ | 16.1l | The UK House Price Index's tables 3b and 5b, the changes over a year in the average prices of first-time buyers and former owner occupiers and of cash and mortgage buyers, which 16.1j leaves out, as two declarations beside 16.1j's table 4b: each writes a month or two as an Excel date, `2025-07-01`, among months written as text, `Jun 2025`, so no one `time_format` reads its months. 16.1j's `params.period_cells` now writes a date in a column of dates as the column's `time_format` writes it, `Jul 2025`, and refuses a date that is not the first day of the period it falls in, as `2025-07-15` | As 16.1b |
| ☑ | 16.1m | The UK House Price Index by local authority, from HM Land Registry's UK HPI full file, not the ONS's workbook, whose local authorities' tables each hold one month, named in their title alone, and never revised: one CSV of every month of every area, 405 from the UK to each local authority, as last revised, put each month beside the months before it at a url of the month its figures run to, `UK-HPI-full-file-2026-10.csv`, which no page that lasts links, so found by a new `newest_month_file` pattern that asks after each month's file with a HEAD, from the clock's month back as many months as its source's `params.months_back` says, a month answering 404 not yet published, any other answer failing, and one key, `all`, each month's file a version it held, read as `http_file`'s is | As 16.1b; the newest month's file is found back from the clock's month, a release later than its source allows fails the fetch and keeps what is held, a refusal other than 404 fails rather than taking an older file, and so does the file last fetched answering 404, as one withdrawn would, rather than putting readers back on the month before, and of every build only `report.price_paid_by_year`'s code hash moves |
| ☑ | 16.2a | GOV.UK statistical data sets published as CSV (`govuk`), each found on its page through the Content API by the `govuk_attachment` pattern: DESNZ's stacked electricity and gas consumption by region and by strategic authority, Defra's straights feed prices and its wholesale fruit and vegetable prices | As 16.1b, a new release being found by its attachment's new url |
| ☑ | 16.2b | GOV.UK statistical data sets read as spreadsheets, each workbook found on its page as 16.2a's files are and its table read as 16.0's, by the `govuk_spreadsheet` pattern: ten of DESNZ's price tables, one from each of ten pages, the consumer price indices of fuels by month, household spending on energy, supplier switching by quarter, power producers' fuel prices, industrial fuel price indices, non-domestic fuel prices, petroleum product prices by month, diesel prices across the EU by month, and domestic and non-domestic electricity prices across the EU by year. Switching by month and petrol prices with tax are left out for their years written with fractions, and their sibling sheets taken | As 16.1b, a new release being found by its workbook's new url |
| ☑ | 16.2c | DfT's and Defra's tidy GOV.UK tables through `govuk_spreadsheet`, with no new code: public EV chargers by region, bus journeys by region, local bus fares, and wild bird and bat populations. Air traffic since 1950 is left out, as its years carry their notes and revision marks in the cell, and port freight, as its two 2002 rows with no port would put nulls in its key; both wait for 16.2g | As 16.2b |
| ☑ | 16.2d | MHCLG's tidy GOV.UK tables through `govuk_spreadsheet`, eight with no new code, five of them ODS: fire incidents by authority and quarter (FIRE0102) and by nation (FIRE0101) and fire response times (FIRE1001), each read from its workbook's tidy data sheet, the quality of planning decisions, major, county and non-major (P152a, P152b and P154), the county table keyed by an authority's name beside its code, dwellings started and completed by quarter (live table 213), and council tax receipts by year (table 1) | As 16.2b |
| ☑ | 16.2e | The Home Office's GOV.UK tables through `govuk_spreadsheet`, with no new code, each read whole and checked for a key held twice, as a pivot table's source may hold one, and holding none: from the immigration system statistics' detailed datasets, citizenship grants and asylum initial decisions, and from the sponsorship transparency data, an ODS workbook, sponsor licence applications and action taken against sponsors. People claiming asylum by prior route, Asy_D01a, is taken in the place of the asylum claims dataset this row named, Asy_D01, as Asy_D01 holds six keys each on two rows that no column tells apart, and Asy_D01a, the workbook's other table of claims, holds none; Asy_D01 waits for 16.2h | As 16.2b |
| ☑ | 16.2f | The GOV.UK tables with a column a period, read as a row a period through 16.0b's `params.period_columns`, which 16.1g lets `govuk_spreadsheet` read, with no new code: twelve tables from nine pages. DfT's passenger journeys on local buses by authority, all and on elderly and disabled passes (BUS01e and BUS01g), public EV charging devices by local authority (table 1a), terminal passengers by airport (AVI0102e) and average speeds on local 'A' roads by authority (CGN0503d); MHCLG's dwelling stock by district (live table 125), all and long-term vacant dwellings by district (615), households on housing registers by authority (600) and affordable homes completed by tenure (1000); DCMS's museum and gallery visits by month (table 1a); and the Home Office's British citizenship by year since 1962 (Cit_02). Left out for 16.2i, as each needs new code: the Home Office's other summary tables, MHCLG's live table 120 and council tax support, DfT's PORT0502, ENV0101 and ENV0201, and Defra's family food, for the columns after their periods that are no period; DCMS's visits by quarter, for a revision's mark in a figure's cell; MHCLG's live table 122, whose key holds nulls; Defra's agri-environment figures, written as text with commas; and Defra's farm structure by region, which heads a year `2020(3)`, so none of Defra's is taken. Left for 16.2j, as each reads with no new code but would make this step too big to review: AVI0102's other tables, the EV devices per 100,000 people, CGN0503's and CGN0404's other tables, RFS0104's goods by commodity, live tables 1000 by funding stream, 600 by region and 116, BUS08b's concessionary passes, Cit_03 and the rough sleeping snapshot's table 1 | As 16.2b |
| ☑ | 16.2g | The two DfT tables 16.2c left out, through `govuk_spreadsheet`: air traffic at UK airports since 1950 (AVI0101), with no new code, its years' notes and revision marks in the cell, as `1990 [Note 3]` and `1994 [r] [Note 4]`, read apart from the year by 16.1j's `params.period_cells`; and port freight by port, route and cargo (PORT0499), whose two 2002 rows with no `Major Port` carry nothing, every figure 0 or empty, so are passed over and counted by a new optional `params.keyless_rows`, the number of rows whose key has an empty cell and that carry nothing, so a release with one more or one fewer fails the build, and a row with no port that carries a figure is built for `primary_key_not_null` to hold back | As 16.2b |
| ☑ | 16.2h | Rows that repeat a key with no column to tell them apart, as a pivot table's source gives them, each kept and counted, a whole copy too, as the publisher's own totals count every row, as the owners decided on 2026-12-30: a table setting, `repeats_keys = true`, with which the config-driven build of any pattern adds `repeat`, each row's place among its key's rows in the source's order, which joins the declared key, so the primary key is checked over both; every table that does not set it built as before. Taken up by the Home Office's asylum claims by age, sex and location, Asy_D01, six keys each on two rows among 87,449, three of the pairs whole copies, and its citizenship applications, Cit_D01, 888 keys on 4,229 of its 25,952 rows, 676 of them whole copies, which the Home Office's own totals count; Asy_D01a, which 16.2e took in Asy_D01's place, stays. NHS England's specialist advice, which 16.3d left out, takes it up next with no new code | As 16.2b |
| ☑ | 16.2i | The GOV.UK tables of a column a period 16.2f leaves out whose last period is followed, with no blank column between, by columns that are no period, which the reader takes for periods and a release renames, let in by a new optional `params.after_periods`: how each such column's header cell starts, the starts parted by `;`, every header cell but the id columns that starts so left out and no other, each after every period and one at least there, so a column renamed, moved or added there fails the build. Seven tables from three pages: the Home Office's citizenship summary tables Cit_01 and Cit_04 and asylum summary tables Asy_02a and Asy_05, each year followed by the two years ending in the latest quarter, `Year ending September 2026` among them, `Change in the latest year` and its percentage; MHCLG's live table 120, by `Change 2024-25 to 2025-26 [r] [p]`; and DfT's PORT0502, its tonnage and its units in both directions, by the change from a year before, its four-quarter totals and their change. Left out, each for a row of its own: DfT's ENV0101 and ENV0201, whose columns that are no period come before their years, for 16.2m; Defra's family food, whose editions are attached side by side, for 16.2n; the Home Office's Asy_01a, whose age bands repeat under each group, and Asy_03, whose stocks at the end of September follow its December ones as periods of another kind, each needing new code, for 16.2q; and, as they need no new code but would make this step too big to review, PORT0502's sheets by direction and the Home Office's other summary tables, with MHCLG's council tax support tables 2 to 4, whose quarters are headed `As at 30 June 2015 (Q1)`, once 16.1k leaves what is in round brackets out of a period, for 16.2p. The rest of what this row held before batch D's split moved to 16.1k, 16.2k and 16.2l | As 16.2b, and the columns after a table's periods left out as its source says they start |
| ☑ | 16.2j | The GOV.UK tables of a column a period that 16.2f's survey found read with no new code, left out of 16.2f to keep it reviewable, each through `govuk_spreadsheet` as 16.2f's are, with no new code: twenty-one tables from ten pages. DfT's AVI0102's air transport movements, terminal passengers and freight by service and at summary reporting airports, and its movements and freight by airport (AVI0102a to AVI0102d and AVI0102f to AVI0102i); the EV charging devices per 100,000 people by local authority (table 2a); CGN0503's speeds on local 'A' roads by sub-national transport body and by combined authority, and CGN0404's on the strategic road network by body and by road; RFS0104's goods lifted and moved by commodity; and BUS08b's concessionary passes by authority, its older people's passes per hundred eligible older people among them. MHCLG's live table 1000 by funding stream (1000C), live table 600's regions, live table 116's council dwelling stock by authority, and the rough sleeping snapshot's table 1 by authority, whose totals give `[z]` for their codes, so it is keyed by the code, kept as written, and the region's name. And the Home Office's grants of other types of British nationality (Cit_03). A sheet's markers of no figure, those its shorthand or cover gives and those it writes, are null, as the owners settled on 2026-12-31 | As 16.2b |
| ☑ | 16.2k | The GOV.UK tables of a column a period whose figures are written as text, which 16.2f left out, each through `govuk_spreadsheet` once one of two optional spreadsheet params, each true or false and false when left out, reads it: `params.figure_commas`, a comma between the thousands of each figure, `5,566`, read less them, and a comma anywhere else failing the build, for Defra's agri-environment actions, every figure of which is text; and `params.revision_marks`, for a table of period columns, the revision's mark after a period's figure, `51,995 [r]`, read as the figure and kept, as the owners decided on 2026-12-31, in a true or false column the reader adds beside the value, `marked_revised`, any other mark failing the build, for DCMS's museum and gallery visits by quarter, table 1b, two of whose revised figures are so written | As 16.2b; a figure's comma or mark a table does not declare, or one written otherwise than declared, fails the build, and no text becomes another number |
| ☑ | 16.2l | MHCLG's net additional dwellings by district, live table 122, cut from 16.2i, through `govuk_spreadsheet`, a column a financial year since 2001-02, as 16.2f's tables are read: its four subtotals of each kind of district, Unitary Authorities, London Boroughs, Metropolitan Districts and Non-metropolitan Districts, each with no code and each the sum of the districts of its kind, which a reader sums again, are passed over by a new optional `params.keyless_subtotals`, the number of rows whose key has an empty cell, each passed over whatever it carries, counted among the sheet's own rows before its periods are read as rows, so a release that writes another, gives one a code or leaves an area's code empty fails the build; Barnsley and Sheffield, each on two rows of one name and kind, before and after their recoding, need no new code, as each row has its own code, which keys it. The workbook's sheet by combined authority, LT122_b, is not read | As 16.2b |
| ☐ | 16.2m | DfT's ENV0101 and ENV0201, the petroleum consumption and greenhouse gas emissions of transport, which 16.2i leaves out: each sheet's columns that are no period come before its years, not after them, as 16.2i's `params.after_periods` reads, the first headed by the latest year, `2023 emphasised (Mt)`, which a start cannot name without naming a year, then its share of the total and three percentage changes, renamed each release; and each year is headed with its unit in round brackets, `1990 (Mt)`, so they wait for 16.1k too | As 16.2b |
| ☐ | 16.2n | Defra's family food datasets, which 16.2i leaves out: the page attaches each edition side by side, as `UKHHcons_6Nov25.ods` and `UKHHcons_17Sep26.ods`, so a name's start and end name two files, which `fryer.fetch.named_file` refuses, and a key would need the newest by the date in its name; its quantities by food code are then a column a year, written `1974`, `2001-02` and `201516`, followed by the relative standard error, two percentage changes, their significance, a trend and its reliability, which 16.2i's `params.after_periods` reads | As 16.2b |
| ☐ | 16.2o | 16.2f's twelve wide tables brought into line with what the owners settled on 2026-12-31, as 16.2j reads its tables: a marker of no figure that a sheet's own shorthand or cover gives is read as null though no cell writes it yet, as `[z]` of BUS01e's and BUS01g's figures, so each declaration that lacks one adds it to its nulls, which moves its config hash and rebuilds its key once | As 16.2b |
| ☐ | 16.2p | The GOV.UK tables of a column a period 16.2i leaves out that read with no new code, each through `govuk_spreadsheet` and 16.2i's `params.after_periods`, as 16.2i's are: PORT0502's four sheets by direction, the tonnage and the units inwards and outwards apart; the Home Office's asylum summary tables Asy_00a, Asy_01b, Asy_01c and Asy_02b, declared as Asy_02a is but that the grant rates of Asy_00a and Asy_02b are fractions, so their values `f64`, Asy_09c, whose percentage is headed `% change in the latest year`, Asy_09a and Asy_09b, the people on support at each December's end and then September's, each a month `%b %Y` reads, followed by the change and that percentage, and Asy_06_07, frozen at March 2023; the summary tables of the page's other topics, as visas, settlement and detention, which 16.2i did not survey, each read as it is found; and, once 16.1k leaves what stands in round brackets out of a period, MHCLG's council tax support tables 2 to 4, each quarter headed as `As at 30 June 2015 (Q1)` and read by `As at %d %B %Y`, followed by two percentage changes | As 16.2b |
| ☐ | 16.2q | The Home Office's two asylum summary tables 16.2i leaves out as each needs new code: Asy_01a, the claims by age, whose age bands, as `13 and under`, repeat under each group, all claimants, main applicants and unaccompanied children, each group named only by a row of its own above its bands, so no label is a key until each band is read with its group, as a layout parameter naming the group rows could give; and Asy_03, the claims awaiting an initial decision by how long they have waited, whose years, each the stock at December's end, are followed by the stocks at the end of September, `Sep 2025` and `Sep 2026`, periods of another kind, then their share of the total, so its period needs each year read as its December's end, or the two kinds read apart, before 16.2i's `params.after_periods` leaves out the share | As 16.2b |
| ☑ | 16.3a | NHS England's statistical work areas whose CSV files its WordPress REST API lists, through the `wordpress_pages` listing: A&E attendances and emergency admissions, and cancelled elective operations. NHS Digital's eleven are left out, as `files.digital.nhs.uk`'s `robots.txt` disallows every agent | As 16.1b; a changed page layout fails loudly, not silently |
| ☑ | 16.3b | NHS England's statistics read as spreadsheets with no new code, each a month a key from April 2026 found by the `wordpress_pages` listing and read by `http_spreadsheet`: referral to treatment's four provider measures, incomplete, admitted and non-admitted pathways and new periods, and virtual wards by provider and by ICB | As 16.3a |
| ☑ | 16.3c | A first data row for `http_spreadsheet`, `params.first_row`, for a table whose totals a blank row parts from its rows, each row it passes over a total or that blank row: mixed-sex accommodation breaches by provider site, as the sheet of every provider heads its episodes with the month they are from, which changes each month; the diagnostic imaging dataset's table 1, by provider; and community diagnostic centre activity. Cancer waiting times by ICB is left out for 16.3g, as its sub-category is blank on the 28-day standard's rows, so no primary key is free of nulls, and reading a blank cell as a value would be a new column setting | As 16.3a |
| ☑ | 16.3d | A listing of one static key, the newest file a name reads, for a whole series at a url that changes with each upload, through `http_file`: ambulance system indicators and clinical outcomes, continuing healthcare, patient-initiated follow-up and the RTT dashboard by provider. Specialist advice is left out, as its files by provider and by ICB each give one key twice, in September 2026 | As 16.3a, a new upload being found at its new url |
| ☑ | 16.3e | Spreadsheets through 16.3d's listing, with no new code: the mixed-sex accommodation time series, intermediate care's daily series, and flu, COVID-19 and RSV vaccinations by region and ICB, each the season to date, RSV's the programme's since September 2024 | As 16.3d |
| ☑ | 16.3f | Names of financial years and pages two levels down for the `wordpress_pages` listing: community health services waiting lists, and VTE risk assessment | As 16.3a |
| ☐ | 16.3g | The remaining NHS statistics, each held back by what 16.3b's survey found: NHS Digital's eleven and PROMs, as every file of theirs is on `files.digital.nhs.uk`, whose `robots.txt` disallows every agent; tables no small change reads, with a header over several rows, a column a day or month, or no names over the organisation columns: bed availability, corridor care, discharge delays, integrated urgent care, urgent community response, the community bed audit, genomic testing, wheelchair services and COVID-19 hospital activity; links that name no period: patient safety and the UEC situation reports; collections stopped or stale: the severe mental illness health checks, CYP eating disorders, health visitors, and dental commissioning and workforce; no NHS England data files: screening, child immunisation and Martha's Rule; and cancer waiting times, if 16.3c leaves it out. Bed availability, patient safety and the mental illness checks, which 16.3a counted on a listing of one key, wait for these instead | Each row is taken up as 16.3a's are, or left out with its reason in PLAN.md once what holds it back is settled |
| ☑ | 16.3h | Each NHS England dataset from the earliest period its declaration reads as it stands, as the owners decided on 2026-12-29: three RTT measures from May 2023 and admitted pathways from June 2023, after April 2023's XLS workbooks and admitted pathways' of May 2023, with incomplete pathways' share over 52 weeks declared from March 2025, when it was added; and both virtual ward tables from April 2025, the first month with a sheet of providers and the ICBs' sheet so named. A&E stays at October 2024, after September 2024's file of six columns more, and cancelled operations at 2024-25, after 2023-24's spreadsheet. Older months that need a reader change wait: the ICB table on a sheet named otherwise from April 2024, A&E's months from August 2020 past September 2024's empty columns, and cancelled operations' CSV years of 2021-22 and 2022-23 past 2023-24's workbook | As 16.3a |
| ☑ | 16.3i | Republished files, as the owners decided on 2026-12-30: VTE risk assessment keeps every file of a quarter, its first keyed by the quarter and each revision, which its link says it is, by the quarter and the day its page was published, through a fetch pattern, `http_publications`, whose build adds both to each row; `derived.vte_risk_assessment_latest` holds each quarter's file published last; and VTE starts at 2025-26's first quarter, as each of 2024-25's files is laid out otherwise | As 16.3a; a revision is a new key, not a listing that fails, and no key held moves to another file |
| ☑ | 16.3j | NHS England's specialist advice, which 16.3d left out, as its files by provider and by ICB each give one key on two rows, in September 2026, through 16.3d's newest-file listing with 16.2h's `repeats_keys = true`, with no new code, as the owners decided on 2026-12-30 that such rows are kept and counted, told apart by `repeat`: the requests each month from April 2022 by the acute provider responding and by the ICB they were raised in, by type of advice and whether processed, diverted and in scope of the elective recovery fund, each file's two rows differing by their count, a single request and then 1,578 or 2,435, both of which NHS England's own workbooks count | As 16.3d; a key given on two rows is kept and numbered, not refused |
| ☑ | 16.3k | VTE risk assessment from 2024-25's first quarter, as the owners approved on 2026-12-31 under their decision on NHS starts, each of its eleven files read in the layout of the day it was published, by two column settings that name keys: `absent_from`, the keys whose files lack a column though their keys sort among those that have it, as January 2025's first files give no ICB, operator or standard and those of March to June 2025 no standard; and `time_format_in`, how a key's file writes a date otherwise, as August 2025's revisions write a month as 01/04/2024; and a second name, for a revision linked as VTE risk assessment-2024-25. Nothing before: no quarter was published from 2019-20's fourth to 2023-24's, and 2019-20's and earlier are wide tables linked on the year pages themselves | As 16.3a; each file of a quarter is read in its own layout, a column a key's file lacks is null there and refused where its file has it, and no key held moves to another file |
| ☐ | 16.4a | The public health outcomes framework (`phof`). Waits for OHID's Find public health data API, due in April 2027: Fingertips freezes after its February 2027 update, its domains cannot be given a primary key without nulls by the config-driven build, and 23 of its 170 PHOF indicators carry terms narrower than the OGL | As 16.1b |
| ☑ | 16.4b | UKHSA (`ukhsa`), two of its flu series, through the UKHSA data dashboard's API; the ICU and HDU series is left out for its duplicate row | As 16.1b |
| ☑ | 16.5a | The World Bank (`catalogue/world.csv`, source `wb`): the `world_bank_paged` pattern, one key per indicator holding its whole series, and its first three indicators, population, GDP growth and life expectancy | As 16.1b, a new release being an update of the source, which the probe finds; a slow or timed-out API is retried, not failed at once |
| ☑ | 16.5b | Eurostat (`estat`), its six datasets through `http_file` | As 16.1b |
| ☑ | 16.5c | BIS (`bis`), its first datasets through `http_zip`, from its bulk flat files | As 16.1b |
| ☑ | 16.5d | Our World in Data's CO2 and greenhouse gas emissions file, from its maintained catalogue, through `http_file`. NOAA's two files are left out, as its `robots.txt` disallows them; OWID's energy file waits until the Energy Institute's terms can be read | As 16.1b |
| ☑ | 16.5e | The remaining World Bank indicators, with the statistical performance score per country; military spending is left out, under SIPRI's terms | As 16.5a |
| ☑ | 16.5f | WHO (`who`), through the pieces 16.5a settles | As 16.5a |
| ☑ | 16.5g | Nine more BIS datasets: four whose every row is an observation through `http_zip`, and five that also write a row for each group of series through the `sdmx_grouped_zip` pattern. The four over 50 MB, WS_NA_SEC_DSS, WS_CBS_PUB, WS_DEBT_SEC2_PUB and WS_LBS_D_PUB, are left out | As 16.1b |
| ☐ | 16.5h | IMF (`imf`), once an interface that serves non-browser clients is found: the DataMapper API answered 403 Access Denied to one on 2026-12-24, and is not to be worked around with a browser user agent, as decision 12 settles for the DfE site | As 16.5a |
| ☑ | 16.5i | Two of BIS's four data sets over 50 MB: WS_DEBT_SEC2_PUB through `http_zip` and WS_CBS_PUB through `sdmx_grouped_zip`. WS_LBS_D_PUB, whose member is over the 16 GiB a zip's members may hold, and WS_NA_SEC_DSS, whose header leaves labels with commas unquoted, are left out for the owners | As 16.1b |
| ☑ | 16.5j | BIS's locational banking statistics, WS_LBS_D_PUB, through `sdmx_grouped_zip`: the members of a zip may hold 32 GiB, a zip's members are cleaned a slice at a time, and the store sorts a large table a range at a time, so its 37.3 million rows fit in memory | As 16.1b; and WS_DEBT_SEC2_PUB builds to the same content as before in less memory |
| ☑ | 16.5k | BIS's WS_NA_SEC_DSS through a reader of its own, the `unquoted_header_zip` pattern: its header leaves two labels with commas unquoted, so it reads as 55 columns over rows of 51, and it is checked instead as written, the declared names joined by commas, and its rows read by position, a header written any other way refused | As 16.1b; a header changed, quoted or reordered fails loudly, never read with a field under another column's name |
| ☐ | 16.6 | The factual text feeds (`catalogue/text.csv`), each under its stated licence | Each feed is collected, and one whose terms are not yet read stays off |

## Phase 17: Questions

Decided 2026-12-29: the data is for answering questions, theme by theme, as the plan's [Objective](PLAN.md#objective-what-the-data-is-for) sets out. 17.0 first, then 17.1 and 17.2 in order. 17.3, the survey of the wanted sources, can run beside them, and so can 17.4 to 17.7, each built from data already held. The themes with no step yet, bringing up children, an ageing population, the weather, technology and starting a business, are cut into steps once 17.3 has found what they need.

| | Id | Step | Done when |
|---|---|---|---|
| ☑ | 17.0 | The objective: what the data is for, as ten themes of questions, each with the data held that answers it, the data wanted and what is to build, in PLAN.md; and this phase | Every asset the objective names as held is declared in `datasets/`, and every step it names is in this file |
| ☐ | 17.1 | The questions as config: a file for each theme under `questions/`, read into frozen models, each question naming the derived assets and dashboards that answer it and the sources it still wants. The themes move there from PLAN.md | Each of 17.0's themes loads; a question naming an asset or a dashboard that does not exist fails loudly; a derived asset or dashboard that answers no question fails a test |
| ☐ | 17.2 | The Questions page in the console: each theme and its questions, with the dashboards and assets that answer each, and what each still waits for | Every question links to what answers it, and one with no answer yet says what it waits for |
| ☐ | 17.3 | The wanted sources surveyed, as phase 16's were: each one's terms, `robots.txt` and reachability read, and a row added to `catalogue/` for each that may be collected | Each wanted source is in `catalogue/`, or left out with its reason in PLAN.md |
| ☐ | 17.4 | Where to live in the UK: aggregates per local authority from the data held, prices and sales, crime, collisions and schools, each ranked within its year, and an area profile page that sets two places side by side | As 12.4 |
| ☐ | 17.5 | Hospitals and waiting times: waits by trust each month against the NHS's standards, where it sets one, and each trust's rank within the month, from the referral to treatment, A&E, cancelled operations and diagnostics data held | As 12.4 |
| ☐ | 17.6 | Money going in and out, for a household: pay in real terms beside rents, energy, fuel, food prices and bus fares, for the UK and by region where the data has one | As 12.4 |
| ☐ | 17.7 | Countries compared: each measure the world assets hold ranked within its year, so one country reads across health, wealth, safety, prices and air, with two countries side by side | As 12.4 |

## Phase 18: Knowledge

Decided 2026-12-31: research, reviews and reports of high standing, each tied to the questions it bears on, as the plan's [Knowledge](PLAN.md#knowledge-what-is-known-beyond-the-data) section sets out. 18.0 first, then 18.1. 18.2 to 18.4 and 18.6 need only 18.1; 18.5 and 18.7 need 17.1 too; 18.8 needs 17.2; 18.9 needs phase 15. 18.6 is the first of the publishers' own feeds; the others the plan's table marks for collecting, Our World in Data and the World Bank among them, follow as a step each, cut when 18.6 lands.

| | Id | Step | Done when |
|---|---|---|---|
| ◐ | 18.0 | The knowledge section in PLAN.md: the kinds of knowledge and what counts as high standing, how it is collected and used, and the sources checked; and this phase | Every source the section names has its `robots.txt`, reach and terms recorded, and every step it names is in this file |
| ☐ | 18.1 | The standing rules as config: the kinds as a `StrEnum`, and a file of publishers under `knowledge/` read into frozen models, each with its kinds, its basis and the page that says so | A publisher with no basis, or an unknown kind, fails to load; each kind's test is a function, with tests either side of its bar |
| ☐ | 18.2 | OpenAlex: works for declared queries and named works, kept raw as fetched, built into `openalex.works` with each work's kind, venue, publisher, licence, citation percentile within field and year, and retraction flag | The example's works build; the build-twice check passes |
| ☐ | 18.3 | Europe PMC, for the health and children's questions, with each article's licence and whether its full text is open | As 18.2 |
| ☐ | 18.4 | Crossref's retractions and corrections, joined to works by DOI | A retracted work in the example is marked so, and a corrected one carries its correction |
| ☐ | 18.5 | `derived.readings`: every work from every source, one row per DOI or address, judged by the standing rules and tied to the questions that name it or find it | Each of 17.1's questions lists its readings; a work that fails a rule is left out with its reason; a question naming a work that does not pass fails loudly |
| ☐ | 18.6 | Parliament's library feeds, the briefings of the House of Commons Library, the House of Lords Library and POST, under the Open Parliament Licence | The example's briefings build, each with its publisher, date and licence |
| ☐ | 18.7 | Wikipedia as a map: named articles read where its `robots.txt` allows, each with its quality class, and the works they cite with a DOI passed to 18.5 | A named article's cited works reach `derived.readings`, each judged on its own |
| ☐ | 18.8 | The readings on the Questions page and on each theme's dashboard, under "What is known" | Each question shows its readings, each with its kind and standing, and one with none says so |
| ☐ | 18.9 | Full text where the licence allows, and search, once phase 15's web archive and indexes land | A reading's text can be searched, and one whose licence forbids showing it shows only its metadata and link |
