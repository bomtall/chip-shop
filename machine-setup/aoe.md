# Agent of Empires over Tailscale

[Agent of Empires](https://github.com/agent-of-empires/agent-of-empires) (`aoe`) runs coding agents such as Claude Code in tmux sessions on the server, and serves a web dashboard to drive them from a phone or laptop. Serving it with `--tailnet` keeps the dashboard inside the tailnet.

Placeholders:

- `<admin-user>`: an account that can use `sudo`.
- `<agent-user>`: the account that owns the repos and runs Claude Code. `aoe` runs as this account.
- `<machine>.<tailnet>.ts.net`: the server's name on the tailnet, from `tailscale status`.

## Before starting

- Tailscale is installed and up on the server, as in [tailscale.md](tailscale.md), and on the device you will use.
- tmux 3.4 or newer: `tmux -V`.
- Claude Code is installed for `<agent-user>`.
- In the [Tailscale admin console](https://login.tailscale.com/admin/dns), MagicDNS and HTTPS certificates are enabled.

## Step 1: Let the agent account use `tailscale serve`

As `<admin-user>`:

```sh
sudo tailscale set --operator=<agent-user>
```

`aoe` calls `tailscale serve` itself. Being the operator also lets `<agent-user>` change or stop Tailscale on the machine.

## Step 2: Install `aoe`

As `<agent-user>` (`sudo -iu <agent-user>`). Read the install script before running it:

```sh
curl -fsSL https://raw.githubusercontent.com/agent-of-empires/agent-of-empires/main/scripts/install.sh -o /tmp/aoe-install.sh
less /tmp/aoe-install.sh
bash /tmp/aoe-install.sh
aoe --version
aoe agents
```

`aoe agents` lists the coding agents it found; Claude Code should be among them.

## Step 3: Add the repos

```sh
aoe project add ~/code/chip-shop --default-tool claude
aoe project add ~/code/<other-repo> --default-tool claude
```

## Step 4: Serve the dashboard on the tailnet

```sh
aoe serve --tailnet
```

It prints `https://<machine>.<tailnet>.ts.net` with a sign-in token, and a QR code for a phone. The token changes every 4 hours; `aoe url` prints the current link. `aoe serve --stop` stops it, and `tailscale serve --https=443 off` clears a route left behind.

## Keep it safe

The dashboard can type into a shell on the server, so:

- **Use `--tailnet`, never `--remote`.** `--remote` publishes the dashboard on the internet through Tailscale Funnel.
- **Leave the Docker sandbox off.** It mounts the repo, and the agent's credentials, into a container, and a container can act as root on the host. [AGENTS.md](../AGENTS.md) allows mounting only the repo, read-only.
- **Check where worktrees go** before letting `aoe` give each agent its own git worktree. Agents may write only inside the repo and `/tmp/`.
- **Keep Claude Code's permission prompts on.** Agents started from `aoe` read `AGENTS.md` like any other, and its rules still apply.

## Running it after logout

Started by hand, the dashboard stops when `<agent-user>` logs out. The `aoe` [web dashboard guide](https://github.com/agent-of-empires/agent-of-empires/blob/main/docs/guides/web-dashboard.md) gives a systemd user unit for it. A user unit outlives the login only with lingering on, which `<admin-user>` turns on with `sudo loginctl enable-linger <agent-user>`.
