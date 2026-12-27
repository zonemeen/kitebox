.PHONY: build runner cluster release test test-docker test-hosted test-cluster test-sdk test-egress bench

GOFLAGS_BUILD = -trimpath -ldflags="-s -w"
RUNNER_ARCH ?= $(shell go env GOARCH)
BIN ?= bin

build: runner
	CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -o $(BIN)/kiteboxd ./cmd/kiteboxd

runner:
	GOOS=linux GOARCH=$(RUNNER_ARCH) CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -o $(BIN)/kitebox-runner ./cmd/kitebox-runner

cluster: runner
	GOOS=linux GOARCH=$(RUNNER_ARCH) CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -tags kubernetes -o $(BIN)/kiteboxd-linux ./cmd/kiteboxd

release:
	mkdir -p dist
	set -e; for os in darwin linux; do for arch in arm64 amd64; do \
		name=kitebox-$$os-$$arch; \
		$(MAKE) build GOOS=$$os GOARCH=$$arch RUNNER_ARCH=$$arch BIN=bin/$$name/bin; \
		cp kitebox.json LICENSE bin/$$name/; \
		COPYFILE_DISABLE=1 tar --numeric-owner -czf dist/$$name.tar.gz -C bin \
			$$name/bin/kiteboxd $$name/bin/kitebox-runner $$name/kitebox.json $$name/LICENSE; \
	done; done
	uv build --wheel --out-dir dist sdk/python
	pnpm --dir sdk/typescript install --frozen-lockfile
	pnpm --dir sdk/typescript pack --pack-destination ../../dist
	cd dist && shasum -a 256 *.tar.gz *.whl *.tgz > SHA256SUMS

test:
	go vet -tags kubernetes ./...
	go test -race -tags kubernetes ./...

test-docker: runner
	KITEBOX_TEST_DOCKER=1 KITEBOX_TEST_RUNNER="$(BIN)/kitebox-runner" go test -count=1 -run '^TestDocker$$' .

test-sdk: build
	pnpm --dir sdk/typescript install --frozen-lockfile
	pnpm --dir sdk/typescript run build
	KITEBOX_BIN="$(BIN)" python3 tests/local.py

test-egress: build
	KITEBOX_BIN="$(BIN)" ./tests/egress.sh

bench: build
	go test -run '^$$' -bench . -benchmem .
	KITEBOX_BIN="$(BIN)" python3 tests/local.py bench

test-hosted: build
	PYTHONPATH=sdk/python python3 tests/hosted.py

test-cluster: runner
	./tests/desktop.sh
