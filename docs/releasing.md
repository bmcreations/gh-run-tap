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

From an up-to-date `main` whose CI passed:

```sh
git tag v0.1.0
git push origin v0.1.0
```

The workflow listens for tags matching `v[0-9]+.[0-9]+.[0-9]+*` and stops after 15 minutes. GoReleaser strips the `v`, so the archives and `gh-run-tap version` report `0.1.0`.

## After the release

Check the result on macOS and on Linux (spec check M6):

```sh
brew install bmcreations/tap/gh-run-tap
gh-run-tap version
```

The formula's `brew test` runs `gh-run-tap version` and expects the release's version in the output.

`go install github.com/bmcreations/gh-run-tap/cmd/gh-run-tap@latest` keeps working. Its binary is not stamped, so `gh-run-tap version` reports `dev`.
