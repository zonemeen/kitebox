.PHONY: build runner cluster test test-docker test-cluster

GOFLAGS_BUILD = -trimpath -ldflags="-s -w"
RUNNER_ARCH ?= $(shell go env GOARCH)

build: runner
	CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -o bin/kiteboxd ./cmd/kiteboxd

runner:
	GOOS=linux GOARCH=$(RUNNER_ARCH) CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -o bin/kitebox-runner ./cmd/kitebox-runner

cluster: runner
	GOOS=linux GOARCH=$(RUNNER_ARCH) CGO_ENABLED=0 go build $(GOFLAGS_BUILD) -tags kubernetes -o bin/kiteboxd-linux ./cmd/kiteboxd

test:
	go vet -tags kubernetes ./...
	go test -race -tags kubernetes ./...

test-docker: runner
	KITEBOX_TEST_DOCKER=1 go test -count=1 -run '^TestDocker$$' .

test-cluster: runner
	./tests/desktop.sh
