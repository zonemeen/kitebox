#!/bin/sh
set -eu
umask 077

fail() { echo "$*" >&2; exit 1; }

case "$(uname -s)" in
    Darwin) os=darwin ;;
    Linux)  os=linux ;;
    *) fail "KiteBox requires macOS or Linux." ;;
esac
case "$(uname -m)" in
    arm64|aarch64) arch=arm64 ;;
    x86_64|amd64)  arch=amd64 ;;
    *) fail "KiteBox requires arm64 or amd64." ;;
esac

for tool in docker curl tar openssl jq; do
    command -v "$tool" >/dev/null || fail "Install $tool first."
done
[ "$(docker version --format '{{.Server.Os}}')" = linux ] ||
    fail "Start Docker with Linux containers and try again."

url=http://127.0.0.1:8090
if curl -qs --noproxy '*' --max-time 2 -o /dev/null "$url/readyz"; then
    fail "$url is already in use. No new controller was started."
fi

dir="$HOME/.kitebox"
mkdir -p "$dir"
cd "$dir"
if [ ! -x bin/kiteboxd ] || [ ! -x bin/kitebox-runner ] || [ ! -f kitebox.json ]; then
    name=kitebox-$os-$arch
    release=https://github.com/zonemeen/kitebox/releases/download/v0.1.0
    tmp=$(mktemp -d ./download.XXXXXXXX)
    trap 'rm -r "$tmp"' EXIT
    echo "Downloading $name..."
    curl -qfsSL --retry 2 "$release/SHA256SUMS" -o "$tmp/SHA256SUMS"
    curl -qfsSL --retry 2 "$release/$name.tar.gz" -o "$tmp/archive"
    expected=$(awk -v file="$name.tar.gz" '$2 == file {print $1}' "$tmp/SHA256SUMS")
    actual=$(openssl dgst -sha256 < "$tmp/archive")
    [ "${actual##* }" = "$expected" ] || fail "SHA-256 verification failed for $name."

    # Preserve the Runner's execute bits for the non-root user inside Docker.
    tar -xzpf "$tmp/archive" -C "$tmp"
    mkdir -p bin
    cp -p "$tmp/$name/bin/kiteboxd" "$tmp/$name/bin/kitebox-runner" bin/
    cp "$tmp/$name/LICENSE" .
    [ -f kitebox.json ] || cp "$tmp/$name/kitebox.json" .
fi

image=$(jq -er '.tenants[0].profiles.python.image' kitebox.json)
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
[ -s token ] || openssl rand -hex 32 > token
KITEBOX_TOKEN=$(cat token)
export KITEBOX_TOKEN KITEBOX_DB="$dir/state.db"
nohup ./bin/kiteboxd </dev/null >>kiteboxd.log 2>&1 &
pid=$!
if curl -qfs --noproxy '*' --max-time 2 --retry 8 --retry-connrefused --retry-delay 1 "$url/readyz" &&
    kill -0 "$pid" 2>/dev/null; then
    echo "KiteBox is ready at $url. Stop it with kill $pid"
    echo 'Run the following command in your terminal to use the SDKs.'
    echo 'export KITEBOX_TOKEN="$(cat "$HOME/.kitebox/token")"'
else
    kill "$pid" 2>/dev/null || true
    fail "KiteBox failed to start. See $dir/kiteboxd.log."
fi
