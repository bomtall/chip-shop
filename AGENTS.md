# Working on this repo

Instructions for coding agents, and for people. The design is in [PLAN.md](PLAN.md). The work is cut into small steps in [STEPS.md](STEPS.md).

## What this is

`fryer` is a Python package that will fetch public UK datasets and build versioned tables from them, on a schedule. Step 1.2 removed the old code, so the package starts empty and is built one small step at a time. The old code is in git history, last at commit `91a6517`.

## Before changing anything

- Find the current step in [STEPS.md](STEPS.md). Do that step and nothing else.
- One step, one branch named `step-<id>-<short-name>` cut from an up-to-date `main`, one pull request.
- If a step is unclear, looks wrong, or needs something outside its scope, stop and ask.

## Commands

```sh
uv sync --locked                          # install the locked dependencies
uv run pre-commit install                 # git hooks, once per clone
uv run pre-commit run --all-files         # every check: lint, format, types, shell, lock and the offline tests
uv run pytest -m "not integration and not browser"  # the offline tests alone
```

`uv run pre-commit run --all-files` is the gate. CI runs exactly that on Python 3.14. It runs it again on 3.15 on each push to `main` and weekly, not on pull requests, since 3.15 still builds several dependencies from source; it does not block a merge yet. The git hook runs the same checks on each commit. On `main` the `no-commit-to-branch` check fails by design; work on a step branch.

Some checks fix what they find: ruff, the whitespace and end-of-file hooks, and the lock. Read what they changed before going on. The first run needs the network to fetch the hook environments; after that only `integration` tests do.

uv must be 0.13.0, the version `pyproject.toml` requires; any other version refuses to run here. Install it as [uv's docs](https://docs.astral.sh/uv/getting-started/installation/) describe; the server's copy comes from `machine-setup/setup.sh`, checked against its checksum. uv installs Python 3.14 from `.python-version` if it is missing.

Tests marked `integration` call real data sources. Run them only when asked.

Tests marked `browser` draw the console's pages in headless Chromium. CI installs it, cached by Playwright version, and runs them in a step after the gate, on 3.14 alone. To run them here, download the browser outside `~/` first, as rule 4 asks: `PLAYWRIGHT_BROWSERS_PATH=/tmp/pw-browsers uv run playwright install --only-shell chromium`, then `PLAYWRIGHT_BROWSERS_PATH=/tmp/pw-browsers uv run pytest -m browser --no-cov`.

## Rules that are never broken

1. **Never commit to `main`, push to `main` or force-push. Merge a pull request only as [Merging a pull request](#merging-a-pull-request) says.** Otherwise a person merges, after the other owner has approved.
2. **Commit and push only a step branch, and only once the gate passes; never open a pull request unless asked.** Say what changed, give the link to open the pull request, and stop for review there.
3. **This repo is public.** Never add real usernames, hostnames, IP or e-mail addresses, keys, tokens, passwords, paths containing a person's name, or rows of real data. Use placeholders and synthetic data.
4. **The checkout may be on the production server.** Never use `sudo`. Never run anything in `machine-setup/`. Never write outside the repo, `/tmp/`, and these under `~/`: `~/.cache/uv`, `~/.cache/pre-commit` and `~/.local/share/uv` (uv's and pre-commit's downloads), and `~/.claude` (an agent's own memory and sessions). Never touch the data directories or start a long-running service, except pages served on the tailnet when a person asks, as [below](#serving-pages-on-the-tailnet). A container can act as root on the host, so mount nothing into one except this repo, read-only.
5. **Never get a check to pass by weakening it.** No `--no-verify`. No skipping, deleting or loosening a test, a lint rule, a type check or a validator threshold. No editing `uv.lock` by hand. If a check fails, fix the cause, or stop and say what failed.
6. **Never add a dependency without asking.**
7. **Never read or print secrets.** They live outside the repo; `.env` is ignored by git and stays that way.

## Serving pages on the tailnet

Only when a person asks, since the pages stay up after the session ends. Serve them over HTTPS through Tailscale, which holds the certificate, and to the tailnet alone. Check `tailscale serve status` and `ss -ltn` first, so nothing is served twice.

```sh
setsid nohup python3 -I -m http.server <local-port> --bind 127.0.0.1 --directory <folder> > /tmp/<name>.log 2>&1 &
tailscale serve --bg --https=<port> http://127.0.0.1:<local-port>
tailscale serve status                    # every route served now
tailscale serve --https=<port> off        # remove this route alone
ss -ltnp | grep <local-port>              # the server's pid, to stop it with kill
```

The link is `https://<machine>.<tailnet>.ts.net:<port>/`, without `:<port>` for 443. The server listens on `127.0.0.1` only, never on the tailnet address, so nothing reaches it over plain http. It sits behind a local server because Tailscale serves a folder itself only for root. `--bg` keeps the route across a reboot but the server does not survive one, so the route fails until the server is started again.

Never use `tailscale funnel`, which puts the pages on the internet, or `tailscale serve reset`, which also removes routes set by others, such as the `aoe` dashboard's. All this needs MagicDNS and HTTPS certificates on for the tailnet, and the account set as Tailscale's operator, as in [machine-setup/aoe.md](machine-setup/aoe.md).

## Writing code here

- Match the code around it: naming, comment density, idiom.
- Functions take keyword-only arguments, so every call names what it passes, and are fully typed.
- Give arguments as few defaults as possible, so a call says what it wants instead of inheriting it.
- Every pydantic model inherits `FrozenModel` from `fryer.core.frozen`, so its fields cannot be reassigned and it refuses fields it does not know.
- Say each thing once: a check, a message format, a constant or a test helper has one definition, and the rest import it. Do not join two things that only look alike.
- A fixed set of values is a `StrEnum` with `auto()`, a record is a typed frozen class, an identifier is a `NewType` or an annotated type such as `Key`. No string-keyed dict or positional tuple standing in for a record, and no `model_copy(update=...)`. A string stays where the set is open, such as a column name, or where the text is for people.
- Read the time only from a `Clock` in `fryer.core.clock`, passed in, so a test can freeze it. Every stored or printed time is a `UtcDatetime`.
- Use string methods, not regular expressions. Tests check a message with `in str(raised.value)`.
- Every change in behaviour comes with a test. No network in tests outside the `integration` marker.
- Keep functions small and modules single-purpose. No dead or commented-out code.
- Comments say why, not what. Do not add documentation files; names, types and schemas are the documentation.

## Finishing a step

1. Run `uv run pre-commit run --all-files`.
2. Report the result as it is, including anything that failed or was not run.
3. Update the status marks in [STEPS.md](STEPS.md).
4. Commit, and push the step branch.
5. Say what changed and where a reviewer should look, with the link to open the pull request. Then stop.

## Merging a pull request

An agent may merge a pull request once a person has asked for it, or for its batch, to be merged, and all of these hold:

1. **Another agent has reviewed it.** That agent must not be the one that wrote the change. It starts fresh, either as a new session or as a subagent given the pull request alone, not the author's account of it. It reads the whole diff against these rules and the step in [STEPS.md](STEPS.md), and posts its findings on the pull request as a comment. The agents share one GitHub account, which cannot approve its own pull request, so the comment is the review.
2. **Each finding is settled.** Either it is fixed on the branch, pushed and checked again by the reviewer, or a comment says why it stands.
3. **The branch has the newest `main` merged in, and CI passes on its last commit,** so what CI checked is what lands.
4. **It is merged with `gh pr merge <number> --merge`,** a merge commit like the others, never with `--admin` and never past a failing or missing check.

A person still merges, after the other owner has approved, a pull request that:

- changes these rules or what enforces them: `AGENTS.md`, `CLAUDE.md`, `.claude/`, `.github/` or `.pre-commit-config.yaml`;
- changes `machine-setup/`;
- adds or upgrades a dependency.
