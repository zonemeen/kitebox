"""Check actual NetworkPolicy enforcement in two fresh test namespaces."""
import json
import os
import secrets
import subprocess
from contextlib import ExitStack
from pathlib import Path

context = os.environ.get("KITEBOX_TEST_CONTEXT")
if not context:
    raise SystemExit("Set KITEBOX_TEST_CONTEXT to a dedicated test cluster")
image = json.loads(Path("kitebox.json").read_text())["tenants"][0]["profiles"]["python"]["image"]
work = "kitebox-test-" + secrets.token_hex(6)
control = work + "-control"


def kube(*args, data=None):
    return subprocess.run(["kubectl", "--context", context, *args], check=True, timeout=130,
                          text=True, input=data, stdout=subprocess.PIPE).stdout.strip()


def pod(ns, name, labels):
    listener = """
import socket
with socket.create_server(('0.0.0.0', 8443)) as server:
    while True:
        conn, _ = server.accept()
        conn.close()
"""
    spec = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "labels": labels},
            "spec": {"automountServiceAccountToken": False, "activeDeadlineSeconds": 300, "terminationGracePeriodSeconds": 1,
                     "restartPolicy": "Never", "containers": [{
                         "name": "probe", "image": image, "command": ["python", "-Bc", listener],
                         "securityContext": {"runAsNonRoot": True, "runAsUser": 65532,
                                             "readOnlyRootFilesystem": True, "allowPrivilegeEscalation": False,
                                             "seccompProfile": {"type": "RuntimeDefault"},
                                             "capabilities": {"drop": ["ALL"]}},
                         "readinessProbe": {"tcpSocket": {"port": 8443}, "periodSeconds": 1},
                     }]}}
    kube("-n", ns, "create", "-f", "-", data=json.dumps(spec))


def probe(ns, source, target, allowed):
    addr = kube("-n", work, "get", "pod", target, "-o", "jsonpath={.status.podIP}")
    if not addr:
        raise RuntimeError("Missing target Pod IP")
    result = kube("-n", ns, "exec", source, "--", "python", "-Bc", """
import socket, sys
try:
    socket.create_connection((sys.argv[1], 8443), timeout=2).close()
except (TimeoutError, ConnectionRefusedError):
    print("denied")
else:
    print("allowed")
""", addr)
    if result != ("allowed" if allowed else "denied"):
        raise RuntimeError(f"{source} to {target} unexpectedly {result}")


with ExitStack() as cleanup:
    for namespace in (work, control):
        kube("create", "namespace", namespace)
        cleanup.callback(kube, "delete", "namespace", namespace, "--timeout=120s")
    kube("label", "namespace", control, "kitebox.io/control=true")
    kube("-n", work, "apply", "-f", "deploy/isolation.yaml")
    pod(control, "controller", {"app": "kiteboxd"})
    pod(control, "other", {"app": "other"})
    pod(work, "peer", {"app": "kiteboxd"})
    pod(work, "sandbox", {"kitebox.io/role": "sandbox"})
    for namespace in (work, control):
        kube("-n", namespace, "wait", "--for=condition=Ready", "pods", "--all", "--timeout=120s")
    probe(control, "controller", "sandbox", True)
    probe(control, "other", "peer", True)
    probe(control, "other", "sandbox", False)
    probe(work, "peer", "sandbox", False)
    probe(work, "sandbox", "peer", False)
    print("Verified controller ingress, peer isolation and default egress denial")
