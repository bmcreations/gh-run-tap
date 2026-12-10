# gh-run-tap

gh-run-tap pushes GitHub Actions `workflow_run` state changes into a running agent session, so the agent hears when a run is requested, starts and finishes instead of polling `gh run`. GitHub sends the webhook through a tunnel to a local daemon, `gh-run-tap serve`. The daemon verifies it, keeps the latest state of each run and fans it out over a Unix socket to adapters:

- `gh-run-tap mcp`: a Claude Code channel server, with `subscribe`, `unsubscribe`, `list` and `wait` tools.
- `gh-run-tap stream`: one key's run states as text or NDJSON lines, for an agent that can watch a background command.
- `gh-run-tap wait`: blocks until one key's runs settle, complete or change, then prints a result and exits with a code that says whether any run failed.
- `gh-run-tap t3`: sends one key's run states into a T3 Code thread with `t3 thread send`.

The design and its open questions are in [docs/spec.md](docs/spec.md) and [docs/slice-2-spec.md](docs/slice-2-spec.md).

## Status

Built: the daemon with its Keychain and file secret sources and `--log-file`, the MCP channel adapter with plugin packaging, `stream`, `wait`, `t3`, `version`, the release pipeline, and `setup`, `doctor` and `uninstall`. `t3` has run only against a fake `t3` script so far; whether `t3 thread show` exits non-zero for a missing thread is still open (slice 2 spec, M1). Not built yet: secret rotation. `setup --start-tunnel tailscale` has run only against a fake `tailscale`; the live Funnel test (slice 3 spec, M5) is still open. The daemon saves its dedupe set and run cache to `state.json` beside its socket within 60 s of a change and at shutdown, so a restart keeps replay and still drops a redelivered webhook. Subscriptions are not saved; adapters re-send them when they reconnect. The daemon opens no network connection itself. Started with `--gh <absolute path>`, it runs `gh api` GETs every 60 s while an agent is subscribed, to find transitions whose webhook never arrived; `setup` adds the flag unless given `--no-reconcile`, and `doctor` check D11 reports the poller's state (slice 4 spec, section 4).

## Install

Each `vX.Y.Z` tag publishes archives for macOS and Linux on arm64 and amd64, with a `checksums.txt`, and a Homebrew formula in `bmcreations/tap`. No tag has been pushed yet, so until the first release only `go install` works.

```sh
brew install bmcreations/tap/gh-run-tap
# or
go install github.com/bmcreations/gh-run-tap/cmd/gh-run-tap@latest
```

`gh-run-tap version` prints the version, commit and build date. A `go install` build reports `dev`. [docs/releasing.md](docs/releasing.md) covers cutting a release.

Then connect an agent. The MCP routes below run `gh-run-tap mcp` from the binary you just installed; none of them downloads one.

- Claude Code: `/plugin marketplace add bmcreations/gh-run-tap`, then `/plugin install gh-run-tap@gh-run-tap`. The plugin carries the MCP server and the `gh-run-tap` skill, which tells the agent when to wait on a run and how to read the result.
- Other agents that load skills: `npx skills add bmcreations/gh-run-tap` should find the skill through `.claude-plugin/marketplace.json` and install it, without the MCP server. Nobody has run it against this repository yet; `gh-run-tap setup` below installs the same skill.
- Cursor: open `cursor://anysphere.cursor-deeplink/mcp/install?name=gh-run-tap&config=eyJjb21tYW5kIjoiZ2gtcnVuLXRhcCIsImFyZ3MiOlsibWNwIl19` to add the MCP server.
- Any other MCP client: add a stdio server that runs `gh-run-tap mcp`. `server.json` describes it for the MCP Registry as `io.github.bmcreations/gh-run-tap`; it has not been published there yet.

```json
{ "mcpServers": { "gh-run-tap": { "command": "gh-run-tap", "args": ["mcp"] } } }
```

Last, run `gh-run-tap setup` in a terminal. It stores a webhook secret, installs the daemon as a LaunchAgent on macOS or a systemd user service on Linux, creates the webhook on the repositories or organization you name once it has a public URL, and installs the skill to `~/.agents/skills/gh-run-tap`. For the public URL, run one of the tunnels in [docs/tunnels.md](docs/tunnels.md), or pass `--start-tunnel tailscale` to have setup publish `/webhook` with Tailscale Funnel. `gh-run-tap doctor` checks each piece. `gh-run-tap uninstall` removes the service. The webhooks setup created, the Funnel it started, the skill and the secret go too only when you pass `--hooks`, `--tunnel`, `--skill` or `--secret`, or type yes when it asks about each.

## Build and test

Go 1.27 or later.

```sh
go build ./cmd/gh-run-tap
go test -race ./...
go vet ./...
```

The tests use Unix sockets under `/tmp`, HTTP servers on a free loopback port, and a synthetic secret. They never read the Keychain.

## Running

`serve` reads the webhook secret from the first of three sources that holds one: `GH_RUN_TAP_SECRET`, the login Keychain item with service `gh-run-tap` and account `webhook-secret` (macOS only), then the file `~/.gh-run-tap/secret`. A Keychain error other than "not found", such as a `security` run that takes over 10 s, falls through to the file. The file holds one line, must be a regular file owned by you, and must have no group or other permissions; `serve` refuses it otherwise and names the path. `serve` refuses to start without a secret, or with one under 32 characters.

```sh
# macOS: the Keychain
security add-generic-password -s gh-run-tap -a webhook-secret -w   # prompts for the value
# Linux, or macOS when the daemon cannot reach the Keychain: the file
(umask 077 && mkdir -p ~/.gh-run-tap && openssl rand -hex 32 > ~/.gh-run-tap/secret)

gh-run-tap serve [--port 18470] [--allow-host <tunnel hostname>] [--socket ~/.gh-run-tap/tap.sock] [--log-file ~/.gh-run-tap/serve.log] [--gh /absolute/path/to/gh]
```

With `--log-file`, `serve` writes its log to that file at mode 0600 instead of stderr, including the error when it cannot start. When the file would grow past 5 MiB it is renamed to `<path>.1`, replacing the previous one, so the log never takes more than about 10 MiB. A Go runtime crash goes to a file beside it: `<path>` with its `.log` suffix replaced by `.crash.log` (`serve.log` gives `serve.crash.log`), or `<path>.crash` when it has no `.log` suffix. That file is emptied on start once it is over 1 MiB.

The receiver listens on `127.0.0.1:18470` at `/webhook` and accepts only `127.0.0.1:<port>` and `localhost:<port>` as `Host` unless `--allow-host` adds one. The socket is `~/.gh-run-tap/tap.sock`, mode 0600 in a 0700 directory. The daemon refuses to start if that directory already exists with group or other permissions, and an flock on `tap.sock.lock` keeps a second daemon off the same socket.

To load the channel in an interactive Claude Code session, add `gh-run-tap mcp` as an MCP server named `gh-run-tap` and start Claude Code with `--dangerously-load-development-channels server:gh-run-tap` (spec section 5). The plugin in `plugins/gh-run-tap` is the route for sessions started with `-p` or the Agent SDK, which ignore that flag: it needs a managed settings file that allows the plugin's channel and `--channels plugin:gh-run-tap@gh-run-tap`, and that combination has not been tested yet (spec section 11, item 7). The plugin's launcher looks for `gh-run-tap` in `GH_RUN_TAP_BIN`, `PATH`, `~/.local/bin`, `~/go/bin`, `/opt/homebrew/bin`, `/usr/local/bin` and `/home/linuxbrew/.linuxbrew/bin`, and never downloads one.

### stream, wait and t3

Each command takes one key: `--repo owner/name` plus exactly one of `--sha <hex>`, `--pr <n>` or `--workflow <name>`. Each needs a running daemon and exits 3 if it cannot reach it. stdout carries data only; logs go to stderr.

```sh
gh-run-tap stream --repo acme/app --sha 9f2c1ab [--only-final] [--json] [--ttl-minutes 1440]
gh-run-tap wait   --repo acme/app --pr 42 [--until settled|completed|change] [--timeout 55s] [--after <cursor>] [--json]
gh-run-tap t3     --thread <id> --repo acme/app --pr 42 [--all-states] [--max-messages 20] [--base-dir <dir>] [--dry-run]
```

`stream` prints one line per state, starting with its kind (`run`, `gap`, `down`, `expired`) so a workflow name cannot pass for a notice. It runs until the subscription expires, then exits 0.

`wait` returns early when a run fails. It exits 0 when the runs matched with none red, 6 when any is red, 4 on timeout. The result carries a cursor; pass it to `--after` to wait for the next change. `--until settled` waits 10 s after the last state before it matches, so with a `--timeout` under 10 s only a red run can end the wait early. The MCP `wait` tool runs the same code.

`t3` takes the thread from `--thread` or `GH_RUN_TAP_T3_THREAD`. Each message arrives in the thread as a turn, so it forwards `completed` states only by default, batches states that arrive within 10 s, sends up to 3 messages in a burst and then one a minute, and stops with exit 5 after `--max-messages`. It runs `t3 thread send <id> -` with the message on stdin and without `GH_RUN_TAP_SECRET` in the child's environment; `t3` keeps its own credentials. It checks the thread with `t3 thread show` before subscribing. `--dry-run` prints the messages instead of running `t3`.

[docs/tunnels.md](docs/tunnels.md) has recipes for a Cloudflare tunnel, Tailscale Funnel and smee.io. Whether each tunnel passes the body byte-identical, and which `Host` it sends, is not yet tested.

## Licence

MIT. The `workflow_run` test fixtures in `internal/testdata/octokit` come from octokit/webhooks under its MIT licence; see the `LICENSE` and `SOURCE.md` files there.
