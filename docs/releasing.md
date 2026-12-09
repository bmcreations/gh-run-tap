# Releasing gh-run-tap

A tag of the form `vX.Y.Z` runs `.github/workflows/release.yml`. It builds `gh-run-tap` with GoReleaser for darwin and linux on arm64 and amd64, attaches five assets to a GitHub release, and pushes `gh-run-tap.rb` to the root of `bmcreations/homebrew-tap`. The design is in section 6 of `docs/slice-3-onboarding-spec.md`.

| Asset | Contents |
|---|---|
| `gh-run-tap_<os>_<arch>.tar.gz`, four of them | `gh-run-tap`, `LICENSE`, `README.md` |
| `checksums.txt` | SHA-256 of each archive, four lines |

## Before the first tag

The formula push needs a repository secret named `HOMEBREW_TAP_TOKEN`: a token with `contents: write` on `bmcreations/homebrew-tap`. loupe and trace already share one. Add it before pushing the first tag.

That token can rewrite every formula in the tap, so a compromise of this workflow reaches loupe's and trace's formulae too. The release job is the only job in this repository that holds a write token, and its actions are pinned by commit SHA.

## Dry run

The CI job `release-snapshot` runs the same build on every pull request, with a dummy token and nothing published. To run it locally with GoReleaser v2:

```sh
goreleaser check
HOMEBREW_TAP_TOKEN=dummy goreleaser release --snapshot --clean --skip=publish
```

`goreleaser check` exits 2 and says the configuration "is valid, but uses deprecated properties". The deprecated key is `brews`, kept on purpose (spec choice 11.5), and the CI job accepts that one warning and fails on any other. The snapshot writes to `dist/`, which git ignores:

- `dist/*.tar.gz` and `dist/checksums.txt`, the five release assets.
- `dist/homebrew/gh-run-tap.rb`, the formula. It has no `service` block, since `gh-run-tap setup` writes its own LaunchAgent or systemd unit (choice 11.1).
- `dist/<target>/gh-run-tap`, whose `gh-run-tap version` prints the snapshot version, such as `0.0.0-SNAPSHOT-5f7ea47`.

## Cutting a release

Do not push a tag until PR 3 of the slice 3 spec has merged. The formula's caveat tells people to run `gh-run-tap setup`, and that command arrives in PR 3.

Before tagging, set the new version in `server.json` and in `plugins/gh-run-tap/.cursor-plugin/plugin.json`. A root test fails when the two differ. The Claude Code `plugin.json` has no version on purpose: without one, Claude Code updates the plugin on each commit instead of waiting for a bump.

From an up-to-date `main` whose CI passed:

```sh
git tag v0.1.0
git push origin v0.1.0
```

The workflow listens for tags matching `v[0-9]+.[0-9]+.[0-9]+*` and stops after 15 minutes. GoReleaser strips the `v`, so the archives and `gh-run-tap version` report `0.1.0`.

A pre-release tag such as `v0.2.0-rc.1` also matches. It gets a GitHub release with archives, but the formula is not updated (`skip_upload: auto`), so `brew install` stays on the last full release.

## A failed formula push

GoReleaser creates the GitHub release before it pushes the formula. With a missing or expired `HOMEBREW_TAP_TOKEN`, the job fails after the release exists, and the tap still points at the previous version. To recover, replace the secret, delete the release but keep the tag, then re-run the failed job from the Actions tab:

```sh
gh release delete v0.1.0 --yes
```

## After the release

Check the result on macOS and on Linux (spec check M6):

```sh
brew install bmcreations/tap/gh-run-tap
gh-run-tap version
```

The formula's `brew test` runs `gh-run-tap version` and expects the release's version in the output.

`go install github.com/bmcreations/gh-run-tap/cmd/gh-run-tap@latest` keeps working. Its binary is not stamped, so `gh-run-tap version` reports `dev`.

## Listings

Each listing below is a manual step in a web portal or CLI, and none has been done yet. They point people at the repository; none of them hosts a download (choice 11.4).

### Claude plugin directory

Not done.

1. Run `claude plugin validate --strict .` and `claude plugin validate --strict ./plugins/gh-run-tap` and fix anything they report. With Claude Code 2.1.340 both fail on one warning, the missing `version` in `plugin.json`, and the plugin check also warns that there is no icon. Adding a version means bumping it on every release, since Claude Code then updates the plugin only when the version changes; decide that before submitting.
2. Submit the repository at claude.ai/directory/manage. Submission needs a paid Claude plan.

People can install from the repository's own marketplace without this listing: `/plugin marketplace add bmcreations/gh-run-tap`.

### Cursor marketplace

Not done.

1. Check that `.cursor-plugin/marketplace.json` and `plugins/gh-run-tap/.cursor-plugin/plugin.json` carry the release version.
2. Submit the repository at cursor.com/marketplace/publish.

### MCP Registry

Not done. `mcp-publisher` reads `server.json` at the repository root.

1. `mcp-publisher init` only if `server.json` has to be regenerated; the committed file already passes the root tests.
2. `mcp-publisher login github`, as a member of `bmcreations`, since the name `io.github.bmcreations/gh-run-tap` is checked against the GitHub namespace.
3. `mcp-publisher publish`.
4. Confirm the entry: `curl "https://registry.modelcontextprotocol.io/v0/servers?search=io.github.bmcreations/gh-run-tap"`.

Publish again after each tag, once `server.json` has the new version. The registry refuses a version it already holds.
