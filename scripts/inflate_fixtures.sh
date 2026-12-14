#!/usr/bin/env bash
# Inflate every zipped fixture under test/fixture next to its archive, so the
# sqllogictests can read it as a table directory. Each archive holds its table
# directory at the root (see the .md next to it). Idempotent: an inflated
# fixture is left alone.
#
# Extraction is tool-agnostic. `windows-latest` no longer ships `unzip`, so
# fall back to `7z`, then to `tar` (on Windows that is libarchive/bsdtar, which
# reads zip). Linux/osx runners keep the plain `unzip` path.
set -euo pipefail

FIXTURES="$(cd "$(dirname "$0")/../test/fixture" && pwd)"

inflate() { # $1=zip  $2=dest-dir
  if command -v unzip >/dev/null 2>&1; then
    unzip -q -o "$1" -d "$2"
  elif command -v 7z >/dev/null 2>&1; then
    7z x -y -o"$2" "$1" >/dev/null
  elif command -v tar >/dev/null 2>&1; then
    tar -xf "$1" -C "$2"
  else
    echo "inflate_fixtures.sh: no zip extractor (unzip/7z/tar) for $1" >&2
    return 1
  fi
}

for zip in "$FIXTURES"/*.zip; do
  [ -e "$zip" ] || continue
  name="$(basename "$zip" .zip)"
  if [ -f "$FIXTURES/$name/.hoodie/hoodie.properties" ]; then
    continue
  fi
  inflate "$zip" "$FIXTURES"
  echo "inflated $name"
done
