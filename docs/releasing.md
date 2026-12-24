# Releasing

`pgx` is pre-1.0 and has no tagged releases yet. This document is the
release process; `.github/workflows/release.yml` implements it. The
workflow has never run end-to-end (no tag has been pushed), so treat the
first dry run as part of the process, not a formality.

## What a release ships

One prebuilt binary per target, built with default features
(RabbitMQ/webhook/Elasticsearch/NATS/kv/embed; see
[footprint.md](footprint.md) for sizes), plus `checksums.txt`:

| Asset | Target |
|---|---|
| `pgx-linux-x86_64` | `x86_64-unknown-linux-musl` |
| `pgx-linux-aarch64` | `aarch64-unknown-linux-musl` |
| `pgx-macos-x86_64` | `x86_64-apple-darwin` |
| `pgx-macos-aarch64` | `aarch64-apple-darwin` |
| `pgx-windows-x86_64.exe` | `x86_64-pc-windows-msvc` |

Kafka/parquet/excel/iceberg/MCP builds are not shipped as assets; build
from source with the corresponding `--features` (see README
Installation). Verify a download with `sha256sum -c checksums.txt` in
the directory containing the asset.

## Before the first tag

- **Rename decision.** `pgx` collides with the Go PostgreSQL driver
  (jackc/pgx) in search and the name is taken on crates.io. Renaming
  after the first release breaks every download URL and install
  instruction; decide before tagging, not after.
- Run the workflow once via **Actions → Release → Run workflow**
  (dry run). It builds all five targets, smoke-tests the binaries that
  can execute on their runner (`--version`; the aarch64 Linux leg
  cannot), and generates checksums, but publishes nothing. Fix whatever
  the dry run surfaces — the cross/musl/Windows legs in particular have
  never been exercised.

## Cutting a release

1. Bump `version` in `Cargo.toml` (plain `X.Y.Z`; see the versioning
   policy in [CHANGELOG.md](../CHANGELOG.md)).
2. Rename the CHANGELOG `## [Unreleased]` heading to
   `## [X.Y.Z] - YYYY-MM-DD` and start a fresh Unreleased section.
3. Run `scripts/release_check.sh vX.Y.Z` locally. It fails if the tag
   would not exactly match the Cargo version (suffix tags like
   `v0.1.0-rc1` are rejected on purpose: a shipped binary's
   `--version` must equal its tag) or if the changelog has neither a
   section for the version nor Unreleased content.
4. Commit, then tag and push: `git tag vX.Y.Z && git push origin vX.Y.Z`.
   The workflow re-runs the same checks as a gate job before building,
   and publishes the GitHub Release only for tag pushes.
5. After it finishes, download one asset and `checksums.txt`, verify
   the checksum, and run the binary (`--version`, `doctor` if a
   PostgreSQL is handy). A green workflow that shipped a broken asset
   is still a broken release.

## Known gaps

- No code signing or notarization (macOS Gatekeeper will warn; Windows
  SmartScreen likewise).
- No container image in the release (a separate docker-publish
  workflow exists; it is not part of this process).
- Release notes are auto-generated from commits; the CHANGELOG remains
  the curated record and should be linked from the release body
  manually if the generated notes are thin.
