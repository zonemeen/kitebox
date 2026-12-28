# KiteBox

`cmd/kiteboxd` manages tenants, sandbox leases, and durable state. Each Linux sandbox runs `cmd/kitebox-runner` to manage processes, files, and output. Single-host deployments (Docker and SQLite) and clusters (Kubernetes and PostgreSQL) share the HTTP API and Runner protocol.

## Where to work

- **Lifecycle and storage** — `kitebox.go` coordinates runtime operations, `store.go` handles transactions and migrations, `lease.go` signs leases, and `maintenance.go` reclaims workspaces and purges history. For concurrency changes, check the five invariants in [Architecture, section 4](docs/architecture.md) and `lifecycle_test.go`.
- **HTTP API and SDKs** — Keep `http.go`, `docs/openapi.yaml`, `sdk/python/kitebox.py`, and `sdk/typescript/index.ts` in sync. Preserve the `/v1` contract checked by `api_contract_test.go`. Make new request fields optional. Document user-visible changes in both `README.md` and `README.zh-CN.md`.
- **Execution and recovery** — `execution.go` dispatches commands to `internal/runner/`. See [Agent sessions](docs/agent-sessions.md) for stream recovery and interactive input. For gRPC changes, preserve field numbers and regenerate both Go bindings from `internal/wire/runner.proto`. Return HTTP 409 for execution options a legacy Runner cannot honor.
- **Isolation and networking** — `profile.go` validates operator settings. `internal/docker/` and `internal/kube/` enforce them. Reject startup if required isolation is unavailable. Profile snapshots persist in the database, so keep secrets out of `env` and service arguments. See [Kubernetes deployment](docs/kubernetes.md) for permissions and network policies.

## Build and verify

Run commands from the repository root with Go 1.26+. Use `make build` for the host controller or `make cluster` for the Linux controller with the `kubernetes` tag. Both targets build the Linux Runner. For local debugging, follow the manual steps in the [quickstart](README.md#local-quickstart) to prepare the image and token. Use disposable databases for tests.

| Change | Relevant checks |
| --- | --- |
| Documentation only | Check links and examples. Verify commands against the `Makefile` and [CI](.github/workflows/ci.yml). |
| Go | `make test` runs `go vet` and race tests with the `kubernetes` tag, plus offline Python 3.10+ unit tests. The default run needs no Docker daemon. |
| Evaluation logic only | `PYTHONPATH=sdk/python python3 -m unittest discover -b -s tests` runs without model credentials. |
| TypeScript SDK build | Use Node.js 22.13+ and the pnpm version pinned in `sdk/typescript/package.json`. Run `pnpm --dir sdk/typescript install --frozen-lockfile` followed by `pnpm --dir sdk/typescript run build`. |
| Sandbox and SDK integration | Ensure Docker has the Python image pinned in `kitebox.json`. Use `make test-docker` for runtime behavior, `make test-sdk` for both SDKs, and `make test-faults` for recovery. |
| Storage and compatibility | `make test-postgres` checks concurrency and restore. `make test-compat` checks upgrades, legacy clients, and a live legacy Runner. It requires the local `v0.1.0` Git tag. Both targets require Docker. |

Add regression tests for behavior changes. Run relevant local checks, fix failures introduced by the change, and rerun affected tests. If a dependency is missing, complete the remaining checks and report what remains unverified and why.

See [Development and testing](README.md#development-and-testing) for isolation and release prerequisites. `make eval-soak` defaults to six hours. Use `KB_ROUNDS=12 make eval-soak` for a short run. Run `make eval-agent` only when explicitly asked for a live model evaluation. It consumes the signed-in account's Codex quota.

## Code Review Rules

- **Tenant isolation** — Only `/healthz` and `/readyz` allow anonymous access. Verify tenant ownership even when the caller knows the resource ID, including for files, event streams, and port forwarding. Confine Runner file operations to the workspace using `os.Root`.
- **Idempotency and recovery** — Scope idempotency keys by tenant for sandbox creation and by tenant and sandbox for command execution. During retention, return the original record for identical retries and HTTP 409 for conflicting parameters. Commit the execution record before dispatch. After a disconnect, query the original execution or resume its output stream by ID. Record `unknown` if the outcome is still uncertain at termination. Never automatically replay commands or unacknowledged interactive input.
- **Concurrent cleanup** — Keep runtime calls outside database transactions. When reconciliation writes sandbox state, check both `version` and `claim_token` so stale workers cannot overwrite a renewal or deletion. Release quota and workspace ownership only after confirming destruction and marking the sandbox `Terminated`.
