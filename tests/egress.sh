#!/bin/sh
# A local origin on a documentation subnet keeps CI independent of public DNS.
set -eu
cd "$(dirname "$0")/.."
export KB_TEST_NETWORK="kb-test-$(openssl rand -hex 5)"
name=$KB_TEST_NETWORK
image=$(jq -r '.tenants[0].profiles.python.image' kitebox.json)
tmp=$(mktemp -d /tmp/kitebox-proxy.XXXXXXXX)
testnet=""
origin=""
proxy=""
cleanup(){
    if [ -n "$origin" ]; then docker stop -t 1 "$origin" >/dev/null || true; fi
    if [ -n "$proxy" ]; then
        docker stop "$name-proxy" >/dev/null || true
        docker network rm "$name" "$name-uplink" >/dev/null
    fi
    if [ -n "$testnet" ]; then docker network rm "$testnet" >/dev/null; fi
    rm "$tmp/squid.conf"
    rmdir "$tmp"
}
trap cleanup EXIT
sed 's/ pypi.org / packages.test pypi.org /' deploy/squid.conf > "$tmp/squid.conf"
chmod 644 "$tmp/squid.conf"
testnet=$(docker network create --internal --subnet=192.0.2.0/24 "$name-fixture")
origin=$(docker run --rm -d --network "$testnet" --network-alias packages.test --read-only \
    --cap-drop ALL --user 65532:65532 "$image" python -B -c '
import socket
with socket.create_server(("0.0.0.0", 443)) as server:
    server.settimeout(120)
    while True:
        c, _ = server.accept()
        with c:
            c.settimeout(5)
            c.sendall(c.recv(16))')
./deploy/proxy.sh "$name" "$tmp/squid.conf"
proxy=1
docker network connect "$testnet" "$name-proxy"
python3 tests/local.py egress
