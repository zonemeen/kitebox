.PHONY: build runner cluster release test test-docker test-hosted test-cluster test-isolation test-sdk test-egress test-postgres test-faults test-compat test-release bench eval eval-soak eval-agent

GOFLAGS_BUILD = -trimpath -ldflags="-s -w"
# Actions exports RUNNER_ARCH=X64 or ARM64. Go expects amd64 or arm64.
RUNNER_ARCH := $(or $(filter-out X64 ARM64 X86 ARM,$(RUNNER_ARCH)),$(GOARCH),$(shell go env GOARCH))
BIN ?= bin
VERSION := $(shell awk -F'"' '/^const Version / {print $$2}' internal/wire/service.go)
DIST ?= dist/v$(VERSION)

build: runner
	CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -o $(BIN)/kiteboxd ./cmd/kiteboxd

runner:
	GOOS=linux GOARCH=$(RUNNER_ARCH) CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -o $(BIN)/kitebox-runner ./cmd/kitebox-runner

cluster: runner
	GOOS=linux GOARCH=$(RUNNER_ARCH) CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -tags kubernetes -o $(BIN)/kiteboxd-linux ./cmd/kiteboxd

release:
	mkdir -p "$(DIST)"
	set -e; for os in darwin linux; do for arch in arm64 amd64; do \
		name=kitebox-$$os-$$arch; \
		$(MAKE) build GOOS=$$os GOARCH=$$arch RUNNER_ARCH=$$arch BIN="$(BIN)/$$name/bin"; \
		cp kitebox.json LICENSE "$(BIN)/$$name/"; \
		COPYFILE_DISABLE=1 tar --numeric-owner -czf "$(DIST)/$$name.tar.gz" -C "$(BIN)" \
			$$name/bin/kiteboxd $$name/bin/kitebox-runner $$name/kitebox.json $$name/LICENSE; \
	done; done
	uv build --wheel --out-dir "$(abspath $(DIST))" sdk/python
	pnpm --dir sdk/typescript install --frozen-lockfile
	pnpm --dir sdk/typescript pack --pack-destination "$(abspath $(DIST))"
	cd "$(DIST)" && shasum -a 256 kitebox-darwin-*.tar.gz kitebox-linux-*.tar.gz \
		kitebox-$(VERSION)-py3-none-any.whl kitebox-sdk-$(VERSION).tgz > SHA256SUMS

test-release: release
	python3 tests/release.py "$(DIST)" "$(VERSION)"

test:
	go vet -tags kubernetes ./...
	go test -race -tags kubernetes ./...
	PYTHONPATH=sdk/python python3 -m unittest discover -b -s tests

test-docker: runner
	KITEBOX_TEST_DOCKER=1 KITEBOX_TEST_RUNNER="$(BIN)/kitebox-runner" go test -count=1 -run '^TestDocker$$' .

test-sdk: build
	pnpm --dir sdk/typescript install --frozen-lockfile
	pnpm --dir sdk/typescript run build
	KITEBOX_BIN="$(BIN)" python3 tests/local.py

test-egress: build
	KITEBOX_BIN="$(BIN)" ./tests/egress.sh

test-postgres:
	./tests/postgres.sh

test-faults: build
	KITEBOX_BIN="$(BIN)" PYTHONPATH=sdk/python python3 tests/faults.py

test-compat: build
	KITEBOX_BIN="$(BIN)" ./tests/compat.sh

bench: build
	go test -run '^$$' -bench . -benchmem .
	KITEBOX_BIN="$(BIN)" python3 tests/local.py bench

eval: build
	KITEBOX_BIN="$(BIN)" PYTHONPATH=sdk/python python3 tests/eval.py

eval-soak: build
	KITEBOX_BIN="$(BIN)" PYTHONPATH=sdk/python python3 tests/eval.py --soak

eval-agent: build
	KITEBOX_BIN="$(BIN)" PYTHONPATH=sdk/python python3 tests/agent_eval.py

test-hosted: build
	KITEBOX_BIN="$(BIN)" PYTHONPATH=sdk/python python3 tests/hosted.py

test-cluster: runner
	KITEBOX_BIN="$(BIN)" ./tests/desktop.sh

test-isolation:
	python3 tests/isolation.py
