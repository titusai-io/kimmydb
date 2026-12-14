#!/usr/bin/env bash
# Fetch the previous release's kimmyd, for the upgrade test
# (crates/kimmyd/tests/upgrade.rs). Usage: scripts/fetch-previous-release.sh <directory>
#
# Downloads the release's published x86_64 Linux archive, checks it against the
# sha256 pinned in scripts/previous-release (not against the release's own
# checksum file, which would only say the download matches what is published
# now), unpacks it, and prints the path of the binary. Nothing is put in the
# directory until the archive has been checked.
#
#   KIMMY_PREVIOUS_KIMMYD="$(scripts/fetch-previous-release.sh "$RUNNER_TEMP/previous")" \
#     cargo test -p kimmyd --test upgrade -- --ignored
set -euo pipefail

dir="${1:?usage: fetch-previous-release.sh <directory>}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

read -r version sha256 < <(grep -v '^#' "$here/previous-release" | grep -v '^[[:space:]]*$' | head -n 1)
asset="kimmyd-x86_64-unknown-linux-musl"
url="https://github.com/titusai-io/kimmydb/releases/download/v${version}/${asset}.tar.xz"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

curl --fail --silent --show-error --location --retry 3 --output "$work/archive.tar.xz" "$url"
got="$(sha256sum "$work/archive.tar.xz" | cut -d' ' -f1)"
if [ "$got" != "$sha256" ]; then
  echo "kimmyd $version: the archive has sha256 $got, expected $sha256 (scripts/previous-release)" >&2
  exit 1
fi
tar -xJf "$work/archive.tar.xz" -C "$work"
mkdir -p "$dir"
install -m 0755 "$work/$asset/kimmyd" "$dir/kimmyd-$version"
echo "$dir/kimmyd-$version"
