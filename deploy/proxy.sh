#!/bin/sh
# Create two private bridges and a disposable allowlist proxy. One trust domain per pair.
set -eu
network=${1:-kb-packages}
case "$network" in ''|*[!a-z0-9-]*|-*|*- ) echo "Invalid network name" >&2; exit 2;; esac
[ "${#network}" -le 50 ] || exit 2
image=ubuntu/squid@sha256:6a097f68bae708cedbabd6188d68c7e2e7a38cedd05a176e1cc0ba29e3bbe029
conf="$(cd "$(dirname "$0")" && pwd)/squid.conf"
conf=${2:-$conf}
private=$(docker network create --internal --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "$network")
uplink=""
cleanup() {
    docker network rm "$private" >/dev/null
    if [ -n "$uplink" ]; then docker network rm "$uplink" >/dev/null; fi
}
trap cleanup EXIT
uplink=$(docker network create "$network-uplink")
docker run --rm --detach --name "$network-proxy" --network "$network" --network "$network-uplink" \
  --read-only --cap-drop=ALL --security-opt=no-new-privileges --user=13:13 --pids-limit=64 \
  --memory=128m --cpus=0.5 --tmpfs /tmp:size=8m,mode=1777 --tmpfs /var/log/squid:size=1m \
  --tmpfs /var/spool/squid:size=1m --mount "type=bind,src=$conf,dst=/etc/squid/squid.conf,readonly" \
  --entrypoint /usr/sbin/squid "$image" -N -f /etc/squid/squid.conf
trap - EXIT
echo "Profile settings: \"network\": \"$network\", \"https_proxy\": \"http://$network-proxy:3128\""
echo "After terminating all attached sandboxes: docker stop $network-proxy && docker network rm $network $network-uplink"
