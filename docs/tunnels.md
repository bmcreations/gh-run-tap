# Tunnels

GitHub delivers webhooks over the internet, and the daemon listens on `127.0.0.1:18470`. Something has to carry `https://<public host>/webhook` to `http://127.0.0.1:18470/webhook`. This page covers the three tunnels `setup` knows about. Each recipe ends with the `--public-url` to pass to `setup`.

`setup` starts only one of them itself: a Tailscale Funnel, and only with `--start-tunnel tailscale` or a typed `y`. For the other two, you run the tunnel and keep it running.

Two things hold for every tunnel:

- The daemon authenticates each delivery by its HMAC signature, computed over the raw body. A tunnel that re-encodes the JSON fails every delivery with 401. None of the three has been tested for this yet (milestone M5 in [the onboarding spec](slice-3-onboarding-spec.md)).
- The daemon also checks the `Host` header against its `--allow-host` list. `setup` puts the public URL's host there, and loopback hosts are always allowed. Which `Host` each tunnel sends is also part of M5. If `setup`'s ping check reports that host rejections rose, the tunnel sends a `Host` the unit does not allow.

Change `18470` in the commands below if you run the daemon with `--port`.

## Cloudflare named tunnel

A named tunnel keeps one hostname across restarts, so the hook GitHub holds stays valid. You need a Cloudflare account with a zone for the hostname.

```sh
cloudflared tunnel login
cloudflared tunnel create gh-run-tap
cloudflared tunnel route dns gh-run-tap hooks.example.com
```

`create` prints the tunnel's UUID and writes its credentials to `~/.cloudflared/<UUID>.json`. Write a config file that sends only `/webhook` to the daemon:

```yaml
tunnel: <UUID>
credentials-file: /home/you/.cloudflared/<UUID>.json
ingress:
  - hostname: hooks.example.com
    path: ^/webhook$
    service: http://127.0.0.1:18470
  - service: http_status:404
```

`path` is a regular expression, so the anchors keep `/webhook2` or `/webhook/x` from matching. The last rule is the catch-all that cloudflared requires, and cloudflared answers every other path with 404 itself, so only `/webhook` reaches the daemon. cloudflared forwards the path unchanged, so the daemon sees `/webhook`.

Run it, naming the config file:

```sh
cloudflared tunnel --config ~/.cloudflared/config.yml run gh-run-tap
```

Then:

```sh
gh-run-tap setup --public-url https://hooks.example.com/webhook --repo owner/name
```

### Optional: only accept GitHub's addresses

The HMAC check already rejects anything GitHub did not sign. To stop other traffic at Cloudflare's edge as well, block requests from outside GitHub's webhook ranges. GitHub publishes them in the `hooks` list of its meta API:

```sh
gh api meta --jq '.hooks[]'
```

Put those ranges in a Cloudflare IP list, say `github_hooks`, and add a custom WAF rule with action Block:

```
(not ip.src in $github_hooks and http.request.uri.path wildcard "/webhook")
```

GitHub changes these ranges from time to time, and the list does not follow on its own. When it falls behind, deliveries from a new range are blocked and GitHub's delivery log shows the failures.

### Quick tunnel

```sh
cloudflared tunnel --url http://localhost:18470
```

This prints a random `https://<random>.trycloudflare.com` host and needs no account. The host changes every time cloudflared starts, so a hook registered against it points at nothing after a restart. Cloudflare gives quick tunnels no uptime guarantee and caps them at 200 requests in flight. cloudflared forwards every path, and the daemon answers 404 for anything other than `/webhook`.

`setup` treats it as a trial URL:

```sh
gh-run-tap setup --public-url https://<random>.trycloudflare.com/webhook --allow-trial-url
```

## Tailscale Funnel

Funnel publishes a path on your node's `ts.net` name to the whole internet, not only the tailnet. Tailscale's [Funnel docs](https://tailscale.com/kb/1223/funnel) list what the node needs:

- Tailscale v1.52.0 or later for the `tailscale funnel --bg --set-path` syntax setup uses (Funnel itself needs v1.38.3)
- MagicDNS on, and HTTPS certificates enabled for the tailnet
- the `funnel` node attribute for this node in the tailnet policy file
- a public port of 443, 8443 or 10000

### With setup

```sh
gh-run-tap setup --start-tunnel tailscale --repo owner/name
```

`setup` reads `tailscale status --json` and checks that the node is running and has a MagicDNS name, HTTPS certificates, the `funnel` attribute and Funnel allowed on port 443. It does not check the version. It then reads `tailscale serve status --json`. If its own `/webhook` handler is already on port 443 with Funnel on, it keeps it as it is, whatever else 443 serves, since Funnel already publishes that port. Otherwise it stops if anything is on port 443. Then it runs:

```sh
tailscale funnel --bg --yes --https=443 --set-path=/webhook http://127.0.0.1:18470/webhook
```

It reads the serve status back to confirm the handler is there with Funnel on, then registers `https://<node>.<tailnet>.ts.net/webhook` as the public URL. You don't pass `--public-url`; if you do, it has to match that URL.

Only `/webhook` is published. Funnel strips the `/webhook` prefix before proxying, which is why the target ends in `/webhook` too.

`--dry-run` makes only the two read-only `tailscale` calls and prints the `funnel` command it would run.

If the Funnel doesn't start, `setup` keeps the public URL it had saved and skips the webhooks.

### Changing the port

A Funnel `setup` started proxies to the port it ran with. After `setup --port 19000`, the Funnel still points at the old port, and `setup` says so. To move it, pass `--start-tunnel tailscale` with the new port; once the daemon listens there, `setup` points the same `/webhook` handler at it:

```sh
gh-run-tap setup --start-tunnel tailscale --port 19000
```

A Funnel `setup` adopted is never moved; `setup` prints the `tailscale funnel` command that would move it.

If you later set your own URL with `--public-url`, the Funnel no longer carries it. A move would put the Funnel's URL back, so `setup` does not offer one and suggests `gh-run-tap uninstall --tunnel` instead.

### Why setup needs port 443 to itself

Funnel is switched on for a host and port, not for a path. If another handler already serves `/` or `/app` on 443, turning Funnel on for `/webhook` publishes that handler too. `setup` refuses rather than publish something it did not set up. The one exception is its own handler with Funnel already on: the port is public already, so keeping the handler publishes nothing new.

If 443 is in use, you can run the Funnel on 8443 yourself, provided nothing else is on 8443:

```sh
tailscale funnel --bg --https=8443 --set-path=/webhook http://127.0.0.1:18470/webhook
gh-run-tap setup --public-url https://<node>.<tailnet>.ts.net:8443/webhook
```

### Turning it off

```sh
gh-run-tap uninstall --tunnel
```

This removes the `/webhook` handler on port 443 and leaves every other serve handler alone. It runs:

```sh
tailscale serve --https=443 --set-path=/webhook off
```

`uninstall` touches only a Funnel that `setup` started. If the handler was already there when `setup` ran, `setup` adopted it, and `uninstall` prints the command above instead of running it.

Don't use `tailscale funnel reset` or `tailscale serve reset` for this. Both clear every serve and Funnel handler on the node, including ones that have nothing to do with gh-run-tap.

## smee.io

> **The channel URL is a credential.** smee channels have no authentication: anyone who has the URL can watch every payload relayed through it and post their own. For a private repo that means branch names, commit messages and workflow names pass through a public relay in readable form. smee describes itself as a development tool, not for production. Use it to try gh-run-tap out, then move to one of the tunnels above.

Create a channel at https://smee.io, install the client with `npm install --global smee-client`, and run:

```sh
smee --url https://smee.io/<channel> --target http://127.0.0.1:18470/webhook
```

The client posts each payload to `--target`, so only `/webhook` on the daemon receives anything. It posts to `127.0.0.1`, which the daemon allows without an `--allow-host` entry.

```sh
gh-run-tap setup --public-url https://smee.io/<channel> --allow-trial-url
```

`setup` prints the channel as `https://smee.io/<redacted>` and stores the real URL only in its 0600 state file and in the hook itself. Anyone else who can read that file or the hook's settings can read the channel too.
