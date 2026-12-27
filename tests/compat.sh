#!/bin/sh
# Build the published baseline without changing the checkout or the user's DB.
set -eu
cd "$(dirname "$0")/.."
old=$(mktemp -d /tmp/kitebox-compat.XXXXXXXX)
trap 'rm -r "$old"' EXIT
git archive v0.1.0 | tar -xf - -C "$old"
KITEBOX_API_BASELINE="$old/docs/openapi.yaml" go test -count=1 -run '^TestOpenAPI$' .
make -C "$old" build BIN="$old/bin" RUNNER_ARCH="$(go env GOARCH)"
pnpm --dir "$old/sdk/typescript" install --frozen-lockfile
pnpm --dir "$old/sdk/typescript" run build
PYTHONPATH=sdk/python python3 tests/upgrade.py "$old"
