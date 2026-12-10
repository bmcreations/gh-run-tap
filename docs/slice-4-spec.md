# gh-run-tap Slice 4: persistence, reconciliation and the stuck notice

Status: approved. Nothing here is built yet. **Open** marks a claim nobody has verified. Section 11 records the decisions, all A defaults.

## 1. Goal

Two gaps remain after Slice 3.

- A daemon restart empties the dedupe set and the run cache. A redelivered event is fanned out twice, an adapter that reconnects gets no replay, and `setup` warns about it before every restart (slice 3 §4.5).
- A missed webhook is silent. If the tunnel is down or a delivery fails, a subscribed agent waits for a `completed` that never arrives, and a run that sits queued for an hour looks the same as one whose event was lost (spec §3.5).

This slice ships three things:

- **Persistence.** The dedupe set and the run cache survive a `serve` restart in one 0600 file.
- **Reconciliation.** While subscriptions exist, the daemon polls GitHub through the person's `gh` for the runs those subscriptions cover, and feeds a transition it missed into the same pipeline a webhook uses.
- **Stuck notice.** When a poll confirms that a subscribed run has sat in one non-terminal state past a threshold, subscribers are told once.

Non-goals:

- Persisting subscriptions. Adapters re-send them after a reconnect, as today (choice 11.13).
- Polling anything no active subscription covers. With zero subscriptions the daemon makes zero GitHub calls.
- Reading, storing or asking for a GitHub token. Every call goes through `gh`, as in slice 3.
- GitHub Enterprise Server. Calls go to `github.com` only.
- Job or step detail, cancelling or re-running a run.
- A write-ahead log (choice 11.11).

**Numbering.** Checks continue from slice 3: automated checks start at B18, live checks at M9. Doctor checks continue at D11.

**What this changes in the merged specs.** Those files are not edited here; the first PR that implements each point updates them.

| Merged text | Change |
|---|---|
| Spec §1: "Detecting a stuck run" is a non-goal | Removed. Section 5 defines what the notice claims |
| Spec §1: "Calling the GitHub API from the daemon. The daemon makes no outbound request" | The daemon opens no network connection itself. Started with `--gh`, it runs `gh api` GETs (section 4). Without the flag it makes none |
| Spec §3.2 line format | Gains `[ (stuck <age>)]` between the attempt and replay parts |
| Spec §3.4: state keyed on `repo + run_id + attempt` | Reworded to match the code: keyed on `repo + run_id`, holding the highest attempt and its highest-ranked state (section 3.5) |
| Spec §3.5: "does not claim to detect a stuck run" | Replaced by a summary of sections 4 and 5 |
| Spec §5: meta keys and instructions item 4 | `stuck_s` and `polled_at` on `kind="run"`; item 4 text in section 5.4 |
| Spec §6 protocol table | Optional fields on `event` lines, two objects in the `status` reply, and the rule that a client drops a line type it does not know |
| Spec §8 slice list, §10.4 | Items (3) and (5) land here, minus subscription persistence |
| Spec §9 | The rows of section 10 |
| Spec §11 item 1 (does a stuck pending run emit `requested`) | Still open. M13 records what GitHub sends |
| Spec §11 item 9 (which `status` values appear) | Answered for the poll path by the mapping in section 4.4, which handles all six |
| Slice 2 §4.3, §5.2, §6.3 | `RunState` fields, the `wait` result field `stuck`, the `t3` footer (section 5.4) |
| Slice 3 §4.4 | The unit's arguments gain `--gh <path>` |
| Slice 3 §4.5 (line 215) | A restart keeps the dedupe set and run cache. The sentence about emptying them leaves the doc and the confirmation prompt; nothing replaces it |
| Slice 3 §5.1 | Doctor checks D11 and D12 |

## 2. What exists today

- `internal/hub` holds everything in memory: `dedupe` (4096 entries, 24 h), `runs` (2048 entries, 24 h after last seen, keyed `repo#run_id`), subscriptions per sink. `hub.New(now)` takes only a clock; nothing exports or imports state.
- `Ingest` runs dedupe, then freshness (`now − updated_at > 24h` is `stale`), then rank (same or lower attempt and state is `superseded`), then caches and fans out.
- `event.Event` has an unexported `allPRs` used for PR matching. It is not in the JSON, so a snapshot of the wire form would lose it.
- `event.Normalize` takes a webhook payload. A REST run object has a different shape (`name` at the top level, no `action`).
- `daemon.Close` stops intake, then closes the hub and socket. `serve` gives it 5 s, which bounds only `http.Shutdown`. launchd kills at 30 s (`ExitTimeOut`).
- `tapsock` client: `event` lines decode with `json.Unmarshal`, so unknown fields are ignored. Any line whose type is not `event`, `gap` or `expired` is treated as the reply to the pending request. The server parses requests with `DisallowUnknownFields`, so a new request field fails against an older daemon.
- `tapclient` passes every live event to its handler and drops a replay unless it is strictly newer than the run's mark. `wait` and `t3` drop any event that is not strictly newer than what they hold (`waiter.apply`, `adapter.merge`).
- `internal/sysexec` runs a child with its own process group, SIGTERM on context end and a 2 s `WaitDelay`. `internal/onboard` has the `gh api --include` caller and `writeFileAtomic`, both unexported.
- The unit sets no environment and `serve` has no `gh` path. `setup` already resolves `gh` to an absolute path for the webhook step.

## 3. Persistence

### 3.1 File and format

`state.json` in the socket's directory (`~/.gh-run-tap/state.json` by default), mode 0600, inside the 0700 directory `privdir.Ensure` already checks. `daemon.Config` gains `StatePath`; `serve` sets it from `--socket`'s directory, and an empty value turns persistence off. Tests that start a daemon on a temp socket therefore never touch the real file.

```json
{"v":1,"saved_at":"2026-12-10T00:23:25Z",
 "dedupe":[{"id":"<delivery>","at":"<RFC3339>"}],
 "runs":[{"seen":"<RFC3339>","activity_at":"<RFC3339>","stuck_at":"<RFC3339>","polled_at":"<RFC3339>","all_prs":[12],
          "event":{"repo":"o/r","run_id":1,"attempt":1,"action":"requested","conclusion":null,
                   "status":"queued","event":"push","workflow":"ci","sha":"…","branch":"main",
                   "title":"…","updated_at":"<RFC3339>","delivery":"…"}}]}
```

- `dedupe` keeps insertion order. `runs` is a list, not a map, so the key (section 3.5) can change without a format change.
- `event` holds normalized fields only. `line`, `url`, `prs`, `replay` and `sub_ids` are left out and rebuilt on load.
- `all_prs` is capped at 64. `activity_at`, `stuck_at` and `polled_at` are absent until sections 4.4 and 5 set them.
- Never written: the webhook secret, any token, a raw payload, a request or response header, an ETag, a subscription.

### 3.2 Writing

- The hub gains `Export()`, which copies state under the lock; marshalling and the write happen outside it.
- The write is the temp-file sequence `onboard.writeFileAtomic` already uses (`O_EXCL|O_NOFOLLOW`, chmod 0600, write, fsync, rename). It moves to `privdir.WriteFile` so `onboard` and the daemon share one copy.
- A flush goroutine wakes every 60 s and writes only if the state is dirty. A new dedupe entry, a cached transition and a `stuck_at` change mark it dirty. A poll that only refreshes `seen`, `activity_at` or `polled_at` (section 4.4) marks it dirty only when the run's `seen` in the last written file is more than 1 h old, so an idle poll cycle writes nothing and a long-tracked run costs one write an hour.
- The shutdown snapshot (section 3.4) is written whether or not the state is dirty. Together with the hourly rule this keeps a run tracked past 24 h from being dropped at the next load and announced again.
- A failed write is logged once per failure streak, counted in `status`, and retried at the next tick. The daemon keeps running on memory.
- A crash loses at most the last 60 s. The cost is a redelivery inside that window being fanned out again.

### 3.3 Loading and recovery

At start, after the socket listener has checked the directory and taken the instance lock, and before either listener serves a request:

1. Remove leftover `state.json.tmp-*` files.
2. Absent file: start empty.
3. Whole-file failure (not a regular file, mode other than 0600, wrong owner, over 16 MiB, JSON error, `v` other than 1): rename it to `state.json.bad`, replacing any earlier one, log one line, start empty. A newer `v` after a downgrade takes the same path.
4. Per entry: a dedupe id must match the delivery pattern; a run passes the same validation and `Sanitize` calls `Normalize` applies. An entry that fails is dropped and counted; the rest load.
5. A timestamp in the future is clamped to now. A dedupe entry older than 24 h and a run last seen more than 24 h ago are dropped. Over a cap, the newest entries win.

**Runs older than 24 h are not replayed after a restart.** `Subscribe` replays what the cache holds, and step 5 applies the same 24 h rule to `seen` that the running daemon applies, so a restart never widens the replay window.

### 3.4 Shutdown order

On SIGINT or SIGTERM, with one deadline per step:

| Step | Deadline |
|---|---|
| 1. Cancel the reconciler (kills an in-flight `gh` through sysexec) and run `http.Shutdown`, both at once | 5 s |
| 2. Final snapshot, taken after intake has stopped | 5 s |
| 3. `Hub.Close`, socket close, wait for goroutines | 5 s |

The total is 15 s, half of launchd's 30 s. A snapshot taken before step 1 would miss a delivery GitHub already received a 2xx for. A step that overruns is logged and the next one starts; the exit code stays 0 on a signal.

### 3.5 Run-cache key

The code keys the cache on `repo#run_id` and keeps the highest attempt; spec §3.4 says `repo + run_id + attempt`. The code stays and the spec text changes (choice 11.12). A re-run supersedes the earlier attempt for every subscriber, and `tapclient`, `wait` and `t3` already key their marks the same way.

## 4. Reconciliation

### 4.1 Switch and `gh`

- `serve --gh <absolute path>` turns the reconciler on. Without the flag it is off and the daemon behaves as in slice 3. The daemon never searches `PATH`.
- `setup` renders `--gh` into the unit with the path it already resolves for the webhook step (as `LookPath` returned it, so a Homebrew symlink survives a `gh` upgrade). `setup --no-reconcile` leaves it out. The plan `setup` prints gains one line: `poll GitHub through gh while agents are subscribed`.
- An install made before this slice keeps its unit, so reconciliation stays off after an upgrade until `setup` runs again. D11 says so (choice 11.6).
- A relative `--gh` is a usage error. A path that is missing or not executable starts the daemon with reconciliation in state `no_gh`, so a removed `gh` cannot put the service in a restart loop.

Every call is `gh api --hostname github.com --method GET --include --jq <projection> [-H "If-None-Match: <etag>"] <path>` through `sysexec`, argv only, no shell. Checked on gh 2.104.0 against this repo on 2026-12-09:

- `--include` and `--jq` print the headers and the projected body together on stdout.
- A per-run GET and a run list both return an `ETag` and `Cache-Control: private, max-age=60`.
- A 304 exits 1, with `HTTP/2.0 304 Not Modified` on stdout and `unexpected end of JSON input` on stderr. The status is read from the stdout line, not from the exit code.
- Five conditional requests answered 304 left `x-ratelimit-used` at 125; three unconditional 200s then raised it to 128. A 304 did not count against the limit.

The child environment is an allowlist, not the daemon's environment:

- Passed through when set: `HOME`, `USER`, `LOGNAME`, `PATH`, `TMPDIR`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`, `XDG_DATA_HOME`, `XDG_RUNTIME_DIR`, `GH_CONFIG_DIR`, `GH_TOKEN`, `GITHUB_TOKEN`, `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY`, `SSL_CERT_FILE`, `SSL_CERT_DIR`, `DBUS_SESSION_BUS_ADDRESS`.
- Forced: `GH_PROMPT_DISABLED=1`, `GH_NO_UPDATE_NOTIFIER=1`, `GH_SPINNER_DISABLED=1`, `GH_TELEMETRY=false`, `NO_COLOR=1`.
- Never passed: `GH_RUN_TAP_SECRET`, `GH_DEBUG`, `GH_HOST`, `GH_ENTERPRISE_TOKEN`.

**Open:** whether `gh` started by a launchd agent or a systemd user unit can read a keyring-stored token, and whether `DBUS_SESSION_BUS_ADDRESS` is enough on Linux (M11).

### 4.2 Poll set

`Hub.PollSet(now)` returns, across all sinks:

- **Selectors:** the distinct `(repo, sha | pr | workflow)` of unexpired subscriptions, each with the earliest time one of its subscriptions was made. `sub` gains a `created` time for this.
- **Tracked runs:** cached runs that are not `completed` and match at least one unexpired subscription.

A cycle starts every 60 s. An empty poll set spawns no process. A new subscription is first polled at the next cycle, not at subscribe time, so a client cannot trigger calls by subscribing in a loop.

### 4.3 Query plan

| Target | Request | Calls per cycle |
|---|---|---|
| Tracked run | `GET /repos/{repo}/actions/runs/{run_id}` | 1 |
| `sha` selector, 40 hex | `GET /repos/{repo}/actions/runs?head_sha={sha}&per_page=30` | 1 |
| `sha` selector, prefix | `GET /repos/{repo}/commits/{prefix}` once, result kept for the subscription's life; then as above | 1, plus 1 once |
| `pr` selector | `GET /repos/{repo}/pulls/{n}` for `head.sha`, then the `head_sha` query | 2 |
| `workflow` selector | `GET /repos/{repo}/actions/runs?per_page=30`, filtered on `name`; one request serves every workflow selector of the repo | 1 per repo |

- Tracked runs get an exact per-run GET because a list page can miss an old queued run in a busy repo. It also returns the latest attempt, so a re-run shows up.
- The workflow selector's page holds the repo's 30 newest runs. A matching run pushed off that page before a poll sees it is not discovered (choice 11.14); once cached by a webhook or an earlier poll, it is tracked by id.
- The projection keeps `id, name, display_title, head_branch, head_sha, event, status, conclusion, run_attempt, updated_at, pull_requests[].number, repository.full_name`. Stdout is read up to 256 KiB; more is an error. A raw 30-run page measured 418 KB on this repo, so the projection is required, not optional.
- Order within a cycle: tracked runs, least recently polled first, then selectors, least recently polled first. The cycle stops at 20 calls or 45 s; what is left goes first in the next cycle.
- Requests are serial: one `gh` process at a time, each with a 10 s timeout plus sysexec's 2 s kill grace.
- ETags live in memory only, 512 entries, least recently used evicted. A value is stored only if it matches `^(W/)?"[\x21\x23-\x7e]{1,128}"$`.

### 4.4 What a poll result does

A polled run becomes an event through `event.FromRun`, which shares `Normalize`'s validation and `Sanitize` calls (workflow 80, branch 80, title 120, status and conclusion tokens, SHA pattern). `Normalize` is split so both paths call the same builder.

- `repo` comes from the request. A response whose `repository.full_name` differs is dropped and counted.
- Action: status `completed` maps to `completed`, `in_progress` to `in_progress`, and `queued`, `requested`, `waiting` and `pending` to `requested`. Any other status drops the run.
- Delivery id: `poll-<run_id>-<attempt>-<rank>`, which fits the delivery pattern. The receiver rejects a webhook whose `X-GitHub-Delivery` starts with `poll-`, so the prefix is reserved.
- PR numbers: the union of the cached run's `allPRs`, the response's `pull_requests`, and the PR of the `pr` selector whose query found the run, capped at 64. The response alone is not trusted: on 2026-12-09 this repo's API returned an empty `pull_requests` for a run with `event: pull_request`.

| Cache holds | Poll returns | Result |
|---|---|---|
| A lower attempt or state | A higher one | `Ingest` as a live event. Counted as `recovered` |
| The same attempt and state, non-terminal | The same | No fan-out. `seen` and `polled_at` refresh, `activity_at` takes the polled `updated_at`, then section 5 is evaluated |
| The same attempt and state, `completed` | The same | Ignored. `seen` does not refresh, so the entry leaves the cache 24 h after it was last seen (section 3.3) |
| A higher attempt or state | A lower one | Ignored |
| Nothing | Non-terminal, matches a selector | `Ingest`. The 24 h freshness gate is skipped: a run that is still queued is current however old its timestamp |
| Nothing | `completed`, found by a `sha` or `pr` selector, `updated_at` within 24 h | `Ingest` |
| Nothing | `completed`, found by a `workflow` selector | `Ingest` only if `updated_at` is within 24 h and not before the selector's earliest subscription |
| Nothing | Anything else | Ignored |

- At most 10 uncached runs are ingested per selector per cycle, newest first. The rest are still uncached at the next cycle and are taken then.
- The last three rows decide what an agent hears about runs no webhook ever reported (choice 11.7). Without the workflow rule, the first poll of a workflow selector would deliver a page of old completed runs as live events.
- A polled event is a normal event from `Ingest` onward: cached, matched, queued per connection, and delivered to `mcp`, `stream`, `wait` and `t3` with no change on their side. A webhook that arrives later for the same transition is `superseded`.
- The cached event's `updated_at` never changes on a same-state poll. `wait`'s cursor compares it against its floor (`cursor.isNew`), so moving it could make an unchanged state count as new. `activity_at` is kept beside the event and never goes on the wire.
- Refreshing `seen` keeps a tracked run in the cache past 24 h while a subscription still covers it. Subscriptions end after 7 days at most, and the 2048-entry cap still applies.
- A poll does not update `last_delivery_at`.

### 4.5 Limits and backoff

| Response | Action |
|---|---|
| 200 | Apply; store the ETag |
| 304 | No change. For a tracked run, treated as "same state" in section 4.4 |
| 401 | State `auth`. Polling stops; one request every 15 min tests whether it is fixed |
| 403 or 429 with `retry-after` | Pause all polling for that long, at least 60 s, at most 1 h |
| 403 or 429 with `x-ratelimit-remaining: 0` | Pause until `x-ratelimit-reset` plus 5 s, at most 1 h |
| 403 or 429 with neither | Pause 60 s, doubling per repeat to 1 h |
| Any 2xx or 304 with `x-ratelimit-remaining` under 500 | Pause until `x-ratelimit-reset`. The token is the person's own; this leaves them a tenth of the hour |
| 404 on a tracked run | After 3 in a row the run leaves the poll set. The cache entry stays |
| 404 on a selector request | That selector backs off 15 min |
| 5xx, timeout, non-zero exit with no status line | That target backs off 60 s, doubling to 1 h. Three timeouts in a row set state `timeout` |

A success clears the backoff it belongs to. Log lines carry the exit code, HTTP status, the two rate-limit numbers and the first line of stderr, sanitized and cut to 200 bytes. Raw headers are never logged.

### 4.6 Reconciler states

`off` (no `--gh`), `no_gh`, `idle` (no subscriptions), `ok`, `auth`, `rate_limited`, `backoff`, `timeout`. The state is in the `status` reply and read by D11. Each change logs one line. A keyring read that blocks looks like `timeout`, not `auth`, because the 10 s limit fires first; D11's text for `timeout` says so.

Adapters are not told when the reconciler is failing (choice 11.8). In any state but `ok`, no stuck notice is produced.

## 5. Stuck notice

### 5.1 What it claims

A tracked run is **stuck** when a poll made at time P returns it in the attempt and state the cache holds, with `updated_at` U (stored as `activity_at`), and `P − U` is at least the threshold: 15 min for `requested`, 60 min for `in_progress` (choice 11.2). The name is `stuck` because `stale` is already the counter for events dropped by the freshness gate (choice 11.1).

The notice says one thing: GitHub reported at P that the run had not changed since U. It does not say the run failed or will not finish. It needs the confirming poll, because without one a quiet run cannot be told apart from a lost `completed` webhook.

**Open:** whether `updated_at` moves while an `in_progress` run's jobs start and finish. If it does not, a single long job trips the 60 min threshold (M13).

### 5.2 Wire format

No new line type and no new request field. The hello stays `{"type":"hello","v":1}`. An `event` line gains two optional fields:

| Field | Type | Meaning |
|---|---|---|
| `stuck_s` | integer ≥ 1, omitted otherwise | Seconds from `activity_at` to the confirming poll, or to now on a replay |
| `polled_at` | RFC 3339, omitted otherwise | Time of the latest confirming poll |

When the condition in 5.1 first holds for a run's attempt and state, the hub sets `stuck_at` on the cached entry and delivers one event to the matching subscriptions: a clone of the cached state with both fields set, `replay` false, delivery `poll-<run_id>-<attempt>-<rank>-s`. It does not pass through `Ingest`, so it touches neither the dedupe set nor the rank check. The per-connection queue carries it like any event. When no subscription matches, the hub sets `stuck_at` and sends nothing; a later poll that finds `updated_at` moved clears that `stuck_at`, so the next stall sends a notice.

Stuck is a property of the cached state, not only a message:

- A replay of that entry at subscribe time carries `stuck_s` and `polled_at` while the latest poll still finds the run unchanged for the threshold, so a `wait` that starts after the notice still learns of it.
- `stuck_at` is in the snapshot, with `stuck_unsent` when no notice went out, so a restart does not fire the notice again. Restore drops `stuck_at` for a state with no threshold or no `polled_at`.
- The next transition replaces the entry and clears it.

`line` gains a part: `<workflow> <state>[ (attempt N)][ (stuck <age>)][ (replay, <age> old)] <url>`, for example `ci requested (stuck 32m) https://github.com/o/r/actions/runs/1`. `<age>` uses the existing `event.Age` format.

The client change that makes a later line type possible ships in this slice: `tapsock.Client` hands only `ok`, `error`, `list` and `status` lines to a pending request and drops any other unknown type (choice 11.10).

### 5.3 Mixed versions

An adapter process can be older or newer than the daemon after an upgrade.

| Client built before this slice, new daemon | Behaviour |
|---|---|
| `mcp`, `stream` | Unknown fields are ignored. The live event reaches the handler and is shown as a `run` whose line carries `(stuck 32m)`, because the client copies `line` from the wire |
| `wait` | Same attempt and state as it holds: dropped. First sight of the run on a replay: stored as an ordinary non-terminal run |
| `t3` | Dropped without `--all-states`. With it, dropped if that state was forwarded, otherwise forwarded as an ordinary state |

A new client against an old daemon sees no stuck fields and behaves as in slice 3. A new `doctor` against an old daemon finds no `reconcile` or `persist` object in the status reply and reports D11 and D12 as WARN with the fix "restart the daemon", not as failures.

### 5.4 Per surface

- **`tapclient`.** The session's replay filter records, beside each run's mark, whether it has delivered that state as stuck. A replay after a reconnect then delivers a stuck state once, and a transition still outranks it. The mark type itself and `wait`'s cursor format do not change, so a stuck event is never "new" to a cursor. `RunState` gains `stuck_s` and `polled_at`.
- **`stream`.** The kind stays `run`: text is `run <line>`, NDJSON is `{"type":"run",…,"stuck_s":1920,"polled_at":"…"}` (choice 11.5). `--only-final` drops it.
- **`wait`.** No new outcome, reason or exit code (choice 11.3). A stuck event updates the known run in place: it is not in `changed`, does not count as new, and does not restart the settle window. The result gains `stuck` (count of pending runs that are stuck) and each entry of `runs` gains `stuck_s`. When `stuck` is above 0 the `next` text is `N run(s) not completed yet, M unchanged for over the stuck threshold; timeout means not yet, not failure.`
- **`t3`.** Forwarded once per run, attempt and state, with or without `--all-states` (choice 11.4). It is coalesced in the 10 s window, spends one token and counts toward `--max-messages`, like any forwarded state. The message uses the event's line and adds one fixed footer: `stuck: not a new state. GitHub still reports the state above; the run may still finish.`
- **MCP channel.** `kind="run"` with two more meta keys, `stuck_s` (digits) and `polled_at`. Instructions item 4 becomes: `No event arrives while a run sits queued, so silence is not success. A run event with stuck_s is a reminder, not a new state: the run has been in that state for stuck_s seconds as of polled_at.` The agent skill (slice 3 §3.3) gets the same sentence.

### 5.5 Rate limit

- One notice per run, attempt and state. It does not repeat (choice 11.9).
- At most 5 notices per poll cycle across all runs. A run no subscription matches takes no slot. The rest wait for the next cycle, so an Actions outage that leaves 50 runs queued takes 10 cycles to report, not one burst.
- `t3`'s token bucket and `--max-messages` apply on top.

## 6. Status, doctor, setup

The `status` reply gains two optional objects. Older clients ignore them.

```json
"persist":   {"loaded":"ok|absent|bad|off","restored_runs":12,"restored_dedupe":80,"dropped":0,
              "last_save_at":"…","save_errors":1,"last_save_failed":true},
"reconcile": {"state":"ok","last_ok_at":"…","paused_until":null,"last_error":"http 401",
              "calls":412,"not_modified":380,"recovered":2,"recovered_since_delivery":0,"stuck":1}
```

`last_save_failed` is present, and `true`, only while the newest save has failed; `save_errors` counts failed saves since start. `last_error` is one of a fixed set (`http <code>`, `timeout`, `exit <n>`, `bad output`), never text from `gh`. `recovered_since_delivery` resets when a webhook delivery verifies. `stuck` counts notices delivered since start, not runs marked with no subscriber.

| Check | OK | WARN | FAIL |
|---|---|---|---|
| D11 reconcile | `ok` or `idle` | `off` (fix: run `gh-run-tap setup`), `no_gh`, `auth` (fix: `gh auth status`), `rate_limited`, `backoff`, `timeout` (fix names the keyring cause), or `recovered_since_delivery` ≥ 2 | never |
| D12 state file | Absent, or loaded and 0600 | Last load moved a file to `state.json.bad`, or the last save failed | Present with a mode other than 0600 or another owner |

D11 never fails because webhooks still work without reconciliation. The `recovered_since_delivery` warning reads `webhooks are not arriving: N transitions were found by polling since the last delivery at <time>`. It covers the non-Tailscale case D8 cannot see (choice 11.15).

`setup` changes: the unit argument and plan line in 4.1, the `--no-reconcile` flag, and the removed restart sentence (section 1 table).

## 7. Exit codes and output

No new exit code.

| Command | Change |
|---|---|
| `serve` | 2 for a relative `--gh`. A bad state file, a missing `gh`, a failed snapshot and a reconciler in any failure state do not change the exit code |
| `wait` | Codes unchanged; a stuck run still ends in 4 at the timeout |
| `stream`, `t3`, `mcp` | Unchanged |
| `doctor` | Exit rule unchanged; D12 can fail, D11 cannot |
| `setup` | Unchanged. `--no-reconcile` is a plain boolean flag |

## 8. Security

- **No secrets at rest.** The state file holds delivery ids, timestamps and normalized, sanitized run fields. B22 greps it for the webhook secret and for payload marker strings.
- **File handling.** 0600 in the 0700 directory, written with `O_EXCL|O_NOFOLLOW` and a rename. A file with another mode, owner or type is never read; it is moved aside. Load is bounded by the 16 MiB cap and the entry caps.
- **A loaded file is untrusted input.** Every run is validated and sanitized again on load, so editing the file cannot put text into an agent's context that a webhook could not.
- **Polled text is untrusted text.** `name`, `display_title` and `head_branch` pass the same `Sanitize` calls and caps as webhook fields before they reach a line, the MCP channel or `t3` (spec §4.4). `title` stays socket-only. B35 runs the slice 1 injection fixture through the poll path.
- **`gh` child.** Absolute path from the unit, argv only, allowlisted environment, 10 s timeout, process-group kill, stdout capped. `GET` only and `github.com` only; the daemon builds every path from a validated repo, an integer and a hex string, and never puts a workflow name in a URL.
- **Token.** The daemon never reads `hosts.yml`, never runs `gh auth token`, and never logs a header.
- **Rate limits.** Serial requests, a per-cycle call budget, ETags, a remaining-quota floor, and `retry-after` honoured (section 4.5).
- **Local clients.** The poll set comes from subscriptions on the 0600 socket, which are already bounded at 32 connections of 32 subscriptions. The call budget holds whatever a client subscribes to.
- **Synthetic ids.** `poll-` deliveries are rejected at the receiver, so a webhook cannot pre-fill the dedupe set against a poll.

## 9. Verification

### 9.1 Automated (`go test -race -count=1 ./...`, `go vet ./...`)

Every test uses a `sysexec.Runner` fake for `gh`, a fake clock and temp directories. No test calls GitHub.

- B18. `tapsock.Client`: an unknown line type during a pending request does not resolve it; an `event` line with unknown fields decodes.
- B19. Snapshot round trip: export, write, restore gives the same dedupe order, runs, `allPRs` and `stuck_at`. The file is 0600 and no temp file remains.
- B20. Restore drops entries past 24 h, clamps future timestamps, drops invalid entries one by one and counts them, and keeps the newest when over a cap.
- B21. Whole-file failures (truncated JSON, unknown `v`, over 16 MiB, mode 0644, symlink): the daemon starts empty, the file is at `state.json.bad`, one log line, `persist.loaded` is `bad`. A second bad file replaces the first. D12 golden output for each `persist` state, and WARN for a slice 3 status reply with no `persist` object.
- B22. With a known secret and deliveries carrying marker strings in non-normalized payload fields, the state file contains neither. The injection fixture is clean after a restore.
- B23. Across a restart: a redelivered id is `duplicate`, a lower state is `superseded`, a new subscription replays the restored run, and an entry aged past 24 h on the fake clock is not replayed.
- B24. Shutdown with a held HTTP connection, a `gh` fake that never returns and a slow writer: each step ends at its deadline, the process returns within 15 s, and the snapshot holds a delivery accepted just before the signal.
- B25. Flush loop: no write while clean, one write per interval while dirty, none for cycles that only refresh `seen` until the written `seen` is 1 h old. A run tracked for 25 h on the fake clock survives a restart without a second stuck notice.
- B26. At 4096 dedupe entries and 2048 runs with every field at its cap, the file is under 16 MiB. The test prints the size; that number replaces the estimates in section 10.
- B27. With no subscriptions the runner is never called over 10 cycles.
- B28. For each selector kind and a tracked run, the exact argv, the environment (allowlist applied, `GH_RUN_TAP_SECRET` and `GH_DEBUG` absent), and never two calls at once.
- B29. The second poll sends `If-None-Match`; a 304 with exit 1 is a success with no change; a malformed ETag is not stored; the cache stays at 512.
- B30. Section 4.4, row by row, plus PR carry-forward with an empty `pull_requests`, the repo mismatch drop, the status mapping, the 10-per-selector cap, and a same-state poll with a newer `updated_at` leaving the wire `updated_at` and a `wait --after` result unchanged.
- B31. A `completed` found only by a poll resolves a `wait`, appears in `stream`, on the MCP channel and in `t3 --dry-run`. The webhook for the same transition, arriving later, is `superseded`.
- B32. 50 targets with a budget of 20: 20 calls per cycle, every target polled within 3 cycles, and a cycle that hits 45 s stops.
- B33. Section 4.5, row by row, on the fake clock, including the reset after a success and the 500 floor.
- B34. A `gh` that hangs is killed at 10 s plus grace; three in a row set `timeout`; shutdown cancels one in flight.
- B35. A polled run with the injection fixture in `name`, `display_title` and `head_branch`, and with an invalid status and SHA: the output matches the webhook fixture's, or the run is dropped.
- B36. Stuck: none before the threshold; none while polls fail; exactly one per attempt and state; cleared by a transition; a late subscriber's replay carries `stuck_s`; a restart does not fire it again; the sixth in one cycle waits for the next.
- B37. Stuck per surface: `stream` text and NDJSON golden output; `wait` fields, `next` text, unchanged settle window and exit codes; `t3` forwards once, spends one token and counts toward `--max-messages`; MCP meta keys.
- B38. Mixed versions: a stuck `event` line decodes into a frozen copy of the slice 3 `event.Event`, and a `wait` cursor written before this slice still parses.
- B39. The receiver rejects a delivery id starting with `poll-`.
- B40. `serve --gh`: relative path exits 2, a missing file starts in `no_gh`. `setup` renders the flag, `--no-reconcile` omits it. D11 golden output for each state, and WARN for a slice 3 status reply with no `reconcile` object.

### 9.2 Manual and live

- M9. macOS under launchd: `launchctl kickstart -k` on the service. The state file is written before the process exits, is 0600, and a subscription made after the restart replays the earlier runs.
- M10. `kill -9` the daemon. It starts again and has lost no more than the last 60 s of deliveries.
- M11. `gh` under launchd and under a systemd user unit, with the token in the keyring and then in `hosts.yml`: record whether polls succeed or time out. Closes the Open in 4.1.
- M12. Test repo, tunnel stopped: subscribe to a SHA, push, and confirm the run arrives by poll. Over 10 minutes, compare `x-ratelimit-used` with `reconcile.calls` and `not_modified`. This measures what a 304 costs.
- M13. A workflow whose job asks for a runner label that does not exist: the notice arrives after 15 min on every surface. On a long `in_progress` run, record whether `updated_at` moves. Closes the Open in 5.1 and adds evidence for spec §11 item 1.
- M14. The slice 3 release binary as `mcp` and `stream` against the new daemon shows the stuck line; as `wait` and `t3` it ignores it.

## 10. Numeric defaults

| Default | Value | What it produces | Measured? |
|---|---|---|---|
| Snapshot flush interval | 60 s, only when dirty | At most 60 writes an hour; a crash loses up to 60 s of deliveries | Not measured |
| Shutdown step deadlines | 5 s each, 3 steps | 15 s total against launchd's 30 s `ExitTimeOut` | Not measured; B24 enforces it |
| State file size cap on load | 16 MiB | A larger file is moved aside. With every field at its cap the file is 6,901,594 bytes (6.6 MiB), 41% of the cap; typical size is about 1.5 MB | At caps measured by B26; typical size estimated |
| Dedupe entries persisted | 4096 (existing cap) | 102 bytes each with a 64-character id, 0.4 MB | Measured by B26 at the id cap |
| Runs persisted | 2048 (existing cap) | About 600 bytes each typical, 1.2 MB; 3,165 bytes each with every field at its cap, 6.5 MB. This repo has 41 runs in total, about 25 KB | Typical size estimated; cap size measured by B26; run count measured 2026-12-09 |
| PR numbers kept per run | 64 | A run tied to more PRs stops matching the rest after a restart or a poll | Not measured |
| `state.json.bad` copies kept | 1 | One bad file at most, up to 16 MiB | n/a |
| Poll interval | 60 s | Equal to the API's `max-age=60`. A missed transition is found within 60 s plus rotation | Header measured 2026-12-09 |
| Seen-refresh write grain | 1 h | A run tracked with no other activity costs one snapshot write an hour | Not measured |
| Calls per cycle | 20 | At most 1200 requests an hour. Only 200s count against the 5000 limit (24% if every answer is one); a 304 cost nothing in the check in 4.1. One SHA subscription with two pending runs is 3 requests a cycle, 180 an hour | 304 cost measured 2026-12-09 on 5 requests; M12 measures the 304 share over 10 min |
| Cycle deadline | 45 s | Cycles never overlap at a 60 s interval | Not measured |
| `gh` call timeout | 10 s, plus 2 s kill grace | Fires before gh's 60 s keyring wait | Not measured |
| Discovery page size | 30 runs | 418 KB raw on this repo; about 12 KB after the projection | Raw size measured 2026-12-09; projected size estimated |
| Stdout cap per call | 256 KiB | About 20 times the projected page | Estimate |
| ETag cache | 512 entries | About 100 KB of memory | Estimate |
| ETag length accepted | 128 characters inside the quotes | The two ETags seen on 2026-12-09 were 64 hex characters | Two values measured |
| Uncached runs ingested per selector per cycle | 10 | A SHA with 40 workflows surfaces in 4 cycles | Not measured |
| Window for an uncached `completed` run | 24 h (the existing freshness value) | A `sha` or `pr` subscriber can be told of a completion up to 24 h old | Not measured |
| `retry-after` clamp | 60 s to 1 h | A header asking for 5 s still pauses 60 s; one asking for a day pauses 1 h and is then retried once | Not measured |
| Margin after `x-ratelimit-reset` | 5 s | Polling resumes 5 s into the new window | Not measured |
| Selector 404 backoff | 15 min | 4 requests an hour against a repo the token cannot see | Not measured |
| Log cut for gh's first stderr line | 200 bytes | One log line stays under about 400 bytes | Not measured |
| Remaining-quota floor | 500 | Polling pauses with 10% of the hourly limit left for the person's own `gh` use | Not measured |
| Backoff base and cap | 60 s, doubling to 1 h | 60, 120, 240, 480, 960, 1920, 3600 s | Base follows GitHub's guidance; cap not measured |
| Auth recheck | 15 min | 4 calls an hour while the token is bad | Not measured |
| 404s before a run leaves the poll set | 3 | 3 calls spent on a deleted run | Not measured |
| Timeouts before state `timeout` | 3 | State changes after about 36 s of hung calls | Not measured |
| Worst-case rotation | 2048 runs plus 1024 selectors at 20 a cycle | A full pass takes about 2.5 h at every cap. Three agents with two subscriptions and four pending runs are 10 targets, all polled every cycle | Arithmetic |
| Stuck threshold, `requested` | 15 min | This repo's latest `ci` run took 80 s end to end, so no notice in normal use | One run measured 2026-12-09 |
| Stuck threshold, `in_progress` | 60 min | Same; a job longer than 60 min may trip it (Open in 5.1) | Not measured |
| Notices per run, attempt and state | 1 | A run that queues then hangs in progress gets 2 at most | n/a |
| Notices per cycle | 5 | 50 stuck runs are reported over 10 min | Not measured |
| D11 webhook-path warning | 2 recovered since the last delivery | One missed delivery does not warn; two in a row do | Not measured |

## 11. Choices

Decided 2026-12-09: the A option for every choice 11.1–11.15. B and C stay as the record of what was rejected.

The user-facing text in this spec is approved: the notice text in section 5.4 and the D11 and D12 messages in section 6.

### Product

**11.1 Name of the notice**
- **A) `stuck` (decided).** Cost: reads as a stronger claim than the notice makes; the text in 5.4 has to carry the limit.
- **B) `idle`.** Cost: an agent may read it as "nothing to do".
- **C) `overdue`.** Cost: implies a deadline GitHub does not have.

**11.2 Thresholds**
- **A) 15 min queued, 60 min in progress (decided).** Cost: an agent hears nothing for the first 15 min of a run with no runner.
- **B) 5 min and 30 min.** Cost: a busy runner pool or a 40-minute job produces notices for healthy runs.
- **C) 30 min and 120 min.** Cost: most `wait` and agent sessions end before the notice.

**11.3 `wait` and a stuck run**
- **A) Fields and `next` text only (decided).** Cost: `wait` still runs to its timeout on a stuck run.
- **B) Return at once with reason `stuck` and a new exit code.** Cost: a new exit code, and an agent that calls `wait` in a loop gets an instant return every time, because the replay is stuck on each call.
- **C) No change to `wait`.** Cost: the notice is invisible to the surface most agents use.

**11.4 `t3` and a stuck run**
- **A) Forward once per state, with or without `--all-states`, spending a token (decided).** Cost: a thread that asked only for final states gets a non-final message, and it counts against `--max-messages` (20).
- **B) Forward only with `--all-states`.** Cost: the default `t3` thread waits in silence on a stuck run.
- **C) Never forward.** Cost: `t3` gains nothing from this slice beyond recovered transitions.

**11.5 Shape in `stream` and MCP**
- **A) Kind `run` with `stuck_s` (decided).** Cost: a consumer that reads only the kind sees a repeated run line.
- **B) A new kind `stuck`.** Cost: a consumer that switches on the four existing kinds meets an unknown one, and the replay of a stuck run would need the same kind to stay consistent.

**11.6 Whether reconciliation is on**
- **A) On for a new `setup`; an existing install stays off until `setup` runs again (decided).** Cost: upgraded installs get no reconciliation until someone reads D11.
- **B) Off unless `setup --reconcile` is passed.** Cost: most installs never turn it on.
- **C) On everywhere, with the daemon finding `gh` on `PATH`.** Cost: an upgrade starts spending the person's API quota with no prompt, and the daemon runs whatever `gh` its `PATH` finds.

**11.7 Runs that finished with no webhook seen**
- **A) Deliver them for `sha` and `pr` selectors within 24 h, and for `workflow` selectors only since the subscription (decided).** Cost: a `sha` subscriber can receive a completion as a live event up to 24 h after it happened. A re-subscribe after a restart resets the selector's subscription time, so a `workflow`-selector run that started and finished while the daemon was down is never delivered.
- **B) Never deliver an uncached completed run.** Cost: with webhooks down, a run that finishes between two polls is never reported.
- **C) Deliver all within 24 h.** Cost: the first poll of a workflow selector sends up to 10 old completions per cycle to every surface.

**11.8 Telling agents the reconciler is failing**
- **A) `status`, D11 and the log only (decided).** Cost: an agent cannot tell a healthy quiet period from one with no polling.
- **B) A notice to adapters.** Cost: a new wire shape, and a message that costs `t3` tokens for a condition the agent cannot fix.

**11.9 Repeating the notice**
- **A) Once per state (decided).** Cost: a run stuck for six hours says so once.
- **B) Repeat every hour, three times at most.** Cost: up to four messages per stuck run on MCP and `t3`.

### Engineering

**11.10 How the notice travels**
- **A) Optional fields on `event` lines, hello stays `v:1` (decided).** Cost: an old `mcp` or `stream` shows it as a repeated run line.
- **B) A new `notice` line type and `v:2`.** Cost: a client built before this slice treats the line as a reply to its pending request, so the client fix has to ship one release ahead.

**11.11 Snapshot or write-ahead log**
- **A) Atomic snapshot every 60 s when dirty (decided).** Cost: a crash loses up to 60 s; each write rewrites the whole file.
- **B) Log plus snapshot.** Cost: an fsync per delivery, compaction and torn-tail recovery code.

**11.12 Run-cache key**
- **A) Keep `repo#run_id` and correct spec §3.4 (decided).** Cost: an earlier attempt's final state is not replayable once a re-run starts.
- **B) Key on attempt as the spec says.** Cost: every client mark and the replay order change, and a re-run doubles a run's cache use.

**11.13 Subscription persistence**
- **A) Not persisted; adapters re-send (decided).** Cost: between a restart and an adapter's reconnect (1 s to 30 s backoff) nothing is polled.
- **B) Persisted.** Cost: a subscription belongs to a connection, so a restored one has no owner and needs an identity scheme on the wire.

**11.14 Discovery for workflow selectors**
- **A) The repo's newest 30 runs, filtered by name (decided).** Cost: in a repo that starts more than 30 runs a minute, a run can be missed until a webhook reports it.
- **B) Resolve the name to a workflow id and query its runs.** Cost: one more call per selector, and names are not unique.

**11.15 Slice 3 follow-up: D8 cannot see a broken non-Tailscale tunnel**
- **A) The D11 `recovered_since_delivery` warning (decided).** Cost: it only fires while an agent is subscribed and runs are happening.
- **B) Leave it for later.** Cost: D8 keeps passing on a dead tunnel.
- **C) An active probe in D8.** Cost: a new outbound request path in `doctor` and a design of its own.

## 12. Out of scope and follow-ups

Three items are left from slice 3:

1. `plugin.json` has no `version`, so `claude plugin validate --strict` fails. Fix touches the manifest, `manifests_test.go` and `docs/releasing.md`.
2. D8 reports nothing for a non-Tailscale public URL. Handled by choice 11.15.
3. After a 422 from webhook creation, `setup` records no hook and D10 reports OK with "no hooks recorded".

Recommendation: ship 1 and 3 together as PR E below. Neither depends on this slice.

Not in this slice and not planned: GitHub Enterprise Server, job-level detail, a persisted ETag cache.

## 13. Implementation breakdown

Each PR is green on its own and can ship alone.

| PR | Contents | Depends on | Checks |
|---|---|---|---|
| A `fix(tapsock)` | Client drops unknown line types | none | B18 |
| B `feat(daemon)` persistence | `privdir.WriteFile` lifted from `onboard`; `Hub.Export` and restore; snapshot codec; flush loop; shutdown order; `persist` in `status`; D12 (slice 3 §5.1); the slice 3 restart sentence and the spec §3.4, §8, §10.4 edits | none | B19–B26, M9, M10 |
| C `feat(reconcile)` | The `gh api --include` caller lifted from `onboard` to a shared package; `event.FromRun`; `Hub.PollSet` and the polled ingest path; the poll loop, ETags and backoff; `serve --gh`; the `setup` flag and plan line (slice 3 §4.4); `reconcile` in `status`; D11 (slice 3 §5.1); spec §1, §3.5 and §11 item 9 edits | B, for merge order only (both edit `hub.go`) | B27–B35, B39, B40, M11, M12 |
| D `feat(stuck)` | `stuck_at` in the hub and snapshot; the wire fields and line part; the replay-filter change; `stream`, `wait`, `t3` and MCP behaviour; instructions and skill text; spec §3.2, §5, §6, §11 item 1 and slice 2 edits | A, B, C | B36–B38, M13, M14 |
| E `chore(onboard)` | Slice 3 follow-ups 1 and 3 | none | One test each |

Each of PRs B, C and D adds its own rows of section 10 to spec §9.

New structure and what it extends: the snapshot writer is `onboard.writeFileAtomic` moved, not a second implementation; the reconciler's `gh` client is `onboard`'s caller moved; the poll loop is a fourth goroutine beside the daemon's HTTP, socket and sweep loops.

Hotspots, where a reviewer should look first:

- `hub.Ingest` and the polled path beside it: the freshness exemption must not reach webhook events.
- `daemon.Close`: the order in 3.4, and that no step can block past its deadline.
- `tapsock.Client.readLoop`: the reply routing change.
- Restore: every loaded field revalidated.
- The `gh` argv and environment builders.
