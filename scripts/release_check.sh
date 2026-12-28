#!/usr/bin/env bash
# Pre-release consistency checks, run by .github/workflows/release.yml
# before any build, and runnable locally:
#
#   scripts/release_check.sh            # checks that need no tag
#   scripts/release_check.sh v0.1.0     # also: tag must match Cargo.toml
#
# Checks:
#   1. Cargo.toml [package] version is a plain X.Y.Z.
#   2. If a tag is given, it is exactly v<version> (the workflow trigger
#      pattern allows suffixes like v0.1.0-rc1; those are rejected here
#      on purpose so a published binary's --version always equals its
#      tag -- cut pre-releases by bumping the version instead).
#   3. CHANGELOG.md has a section for this version or an Unreleased
#      section with content, so release notes are never empty.
set -euo pipefail
cd "$(dirname "$0")/.."

version=$(sed -n '/^\[package\]/,/^\[/ s/^version = "\([^"]*\)"/\1/p' Cargo.toml | head -1)
if [ -z "$version" ]; then
  echo "release_check: no [package] version found in Cargo.toml" >&2
  exit 1
fi
if ! printf '%s' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$'; then
  echo "release_check: Cargo.toml version '$version' is not plain X.Y.Z" >&2
  exit 1
fi

tag=${1:-}
if [ -n "$tag" ] && [ "$tag" != "v$version" ]; then
  echo "release_check: tag '$tag' does not match Cargo.toml version $version (expected v$version)" >&2
  exit 1
fi

if grep -Eq "^## \[?v?$version\]?" CHANGELOG.md; then
  echo "release_check: CHANGELOG.md has a $version section"
elif awk '/^## \[Unreleased\]/{f=1;next} /^## /{f=0} f && NF{found=1} END{exit !found}' CHANGELOG.md; then
  echo "release_check: CHANGELOG.md Unreleased section has content (rename it to [$version] before tagging)"
else
  echo "release_check: CHANGELOG.md has neither a $version section nor Unreleased content" >&2
  exit 1
fi

echo "release_check: OK (version $version${tag:+, tag $tag})"
