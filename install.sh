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

dir="$HOME/.kitebox"
address=127.0.0.1:8090
if [ -f "$dir/kitebox.json" ]; then
    address=$(jq -er '.listen // "127.0.0.1:8090"' "$dir/kitebox.json")
    case "$address" in 127.0.0.1:*) ;; *) fail "Start this custom listener manually." ;; esac
fi
url=http://$address
if curl -qs --noproxy '*' --max-time 2 -o /dev/null "$url/readyz"; then
    fail "$url is already in use. No new controller was started."
fi

local_dir=${KITEBOX_RELEASE_DIR:-}
release=https://github.com/zonemeen/kitebox/releases/latest/download
if [ -n "$local_dir" ]; then
    local_dir=$(cd "$local_dir" && pwd)
elif [ -n "${KITEBOX_VERSION:-}" ]; then
    case "$KITEBOX_VERSION" in
        *[!0-9.v]*|[!v]*) fail "Use a release tag such as v0.1.0." ;;
    esac
    release=https://github.com/zonemeen/kitebox/releases/download/$KITEBOX_VERSION
fi
fetch() {
    if [ -n "$local_dir" ]; then
        cp "$local_dir/$1" "$2"
    else
        curl -qfsSL --retry 2 "$release/$1" -o "$2"
    fi
}
mkdir -p "$dir"
cd "$dir"
if [ -n "$local_dir${KITEBOX_VERSION:-}" ] || [ ! -x bin/kiteboxd ] || [ ! -x bin/kitebox-runner ] || [ ! -f kitebox.json ]; then
    name=kitebox-$os-$arch
    tmp=$(mktemp -d ./download.XXXXXXXX)
    trap 'rm -r "$tmp"' EXIT
    echo "Verifying $name..."
    fetch SHA256SUMS "$tmp/SHA256SUMS"
    fetch "$name.tar.gz" "$tmp/archive"
    expected=$(awk -v file="$name.tar.gz" '$2 == file {print $1}' "$tmp/SHA256SUMS")
    actual=$(openssl dgst -sha256 < "$tmp/archive")
    [ "${actual##* }" = "$expected" ] || fail "SHA-256 verification failed for $name."

    # Preserve the Runner's execute bits for the non-root user inside Docker.
    tar -xzpf "$tmp/archive" -C "$tmp" "$name/bin/kiteboxd" "$name/bin/kitebox-runner" "$name/LICENSE" "$name/kitebox.json"
    [ -x "$tmp/$name/bin/kiteboxd" ] && [ -x "$tmp/$name/bin/kitebox-runner" ] || fail "Missing release executable."
    if [ -s state.db ]; then
        command -v sqlite3 >/dev/null || fail "Install sqlite3 to back up the existing database before upgrading."
        backup=$(mktemp -d ./backup.XXXXXXXX)
        sqlite3 state.db ".backup '$backup/state.db'"
        [ "$(sqlite3 "$backup/state.db" 'PRAGMA integrity_check')" = ok ] || fail "Invalid database backup."
        for file in bin kitebox.json LICENSE; do
            if [ -e "$file" ]; then cp -Rp "$file" "$backup/"; fi
        done
        echo "Pre-upgrade backup: $dir/${backup#./}"
    fi
    # Replace files by rename so active bind mounts keep the old Runner inode.
    mkdir -p bin
    mv -f "$tmp/$name/bin/kiteboxd" "$tmp/$name/bin/kitebox-runner" bin/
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
