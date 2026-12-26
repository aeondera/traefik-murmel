#!/bin/sh
# Loads the plugin under Yaegi v2 the way Traefik does and runs the smoke
# test in test/yaegi. Yaegi v2 has no `test` subcommand; v0 does, and CI runs
# the unit tests under it as well.
#
# Usage: scripts/yaegi-smoke.sh [yaegi-version]   (default: v2.0.2)
set -eu

version="${1:-v2.0.2}"
repo="$(cd "$(dirname "$0")/.." && pwd)"
# Keep the normal module cache: the temporary GOPATH is only for the plugin
# source, and a module cache inside it would be read-only on cleanup.
modcache="$(go env GOMODCACHE)"
gopath="$(mktemp -d)"
trap 'rm -rf "${gopath}"' EXIT

# Traefik resolves plugins from <GOPATH>/src/<import path>.
mkdir -p "${gopath}/src/github.com/aeondera"
ln -s "${repo}" "${gopath}/src/github.com/aeondera/traefik-murmel"

cd "${gopath}/src/github.com/aeondera/traefik-murmel"
GOPATH="${gopath}" GOMODCACHE="${modcache}" GOFLAGS=-mod=mod GO111MODULE=on \
  go run "github.com/traefik/yaegi/v2/cmd/yaegi@${version}" -restricted ./test/yaegi
