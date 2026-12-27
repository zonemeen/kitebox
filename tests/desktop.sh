#!/bin/sh
# Self-contained Docker Desktop integration test. Uses only a fresh namespace,
# a disposable local PostgreSQL instance and the runner built by the caller.
set -eu
cd "$(dirname "$0")/.."
runner="${KITEBOX_BIN:-bin}/kitebox-runner"
test -x "$runner"
scratch=$(mktemp -d /tmp/kitebox.XXXXXXXX)
namespace="kitebox-test-$(openssl rand -hex 6)"
desktop() { kubectl --context docker-desktop -n "$namespace" "$@"; }
engine() { docker --context desktop-linux "$@"; }
desktop create namespace "$namespace"
cleanup(){
  if test -n "${proxy:-}"; then kill "$proxy" 2>/dev/null || true; wait "$proxy" 2>/dev/null || true; fi
  if test -n "${pg:-}"; then engine stop "$pg" >/dev/null; fi
  kubectl --context docker-desktop delete namespace "$namespace" --wait=true --timeout=120s
  if test -S "$scratch/kube.sock"; then unlink "$scratch/kube.sock"; fi
  rmdir "$scratch"
}
trap cleanup EXIT
desktop apply -f deploy/isolation.yaml
desktop apply -f deploy/rbac.yaml
desktop create serviceaccount controller
desktop create rolebinding runner-test --role=kiteboxd --serviceaccount="$namespace:controller"
desktop create -f - <<'YAML'
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: test-runner
spec:
  storageClassName: hostpath
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 64Mi
---
apiVersion: v1
kind: Pod
metadata:
  name: copy-runner
spec:
  automountServiceAccountToken: false
  restartPolicy: Never
  containers:
    - name: copy
      image: redis:7@sha256:2e3eb11462c4e3759e6972678dd051d150ff54b1e60714b3c33b701260172a90
      command: ["sleep", "180"]
      volumeMounts:
        - {name: data, mountPath: /out}
  volumes:
    - name: data
      persistentVolumeClaim: {claimName: test-runner}
YAML
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
pg=$(engine run --rm -d -e POSTGRES_PASSWORD -p 127.0.0.1::5432 --tmpfs /var/lib/postgresql/data postgres:17)
port=$(engine port "$pg" 5432/tcp | cut -d: -f2)
export KITEBOX_TEST_PG="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1:$port/postgres?sslmode=disable"
export KITEBOX_TEST_NS="$namespace" KITEBOX_TEST_SOCKET="$scratch/kube.sock"
kubectl --context docker-desktop --as="system:serviceaccount:$namespace:controller" proxy --unix-socket="$KITEBOX_TEST_SOCKET" --accept-paths="^/apis?/.+/namespaces/$namespace/.*" &
proxy=$!
desktop wait --for=condition=Ready pod/copy-runner --timeout=150s
desktop exec -i copy-runner -- sh -ec 'cat >/out/kitebox-runner && chmod 0555 /out/kitebox-runner' < "$runner"
desktop delete pod copy-runner --grace-period=1
go test -count=1 -tags kubernetes -timeout=6m -v ./internal/kube -run TestDesktop
