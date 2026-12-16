GO ?= $(if $(wildcard /opt/homebrew/bin/go),/opt/homebrew/bin/go,go)
GOLANGCI_LINT ?= golangci-lint
PYTHON ?= python3
IMAGE := github.com/pstpn/gossip
PROJECT_LABEL := io.github.pstpn.project=gossip
TRIALS ?= 10
SEED ?= 42

.PHONY: build-local run-local watch test lint fmt build run measure plots study clean

build-local:
	$(GO) build -o gossip .

run-local: build-local
	./gossip $(if $(ARGS),$(ARGS),-protocol push)

watch: build-local
	./gossip -watch -protocol push -loss 0.2 -failed 16 -interval 500ms -timeout 12s $(ARGS)

test:
	$(GO) test ./...

lint:
	$(GO) vet ./...
	PATH="$(dir $(shell command -v $(GO))):$$PATH" $(GOLANGCI_LINT) run ./...

fmt:
	$(GOLANGCI_LINT) fmt ./...

build:
	CGO_ENABLED=0 GOOS=linux $(GO) build -trimpath -o gossip-linux .
	docker build --label "$(PROJECT_LABEL)" -t $(IMAGE) .

run: build
	docker run --rm --network none $(IMAGE) $(ARGS)

measure: build
	mkdir -p results
	docker run --rm --network none $(IMAGE) -study -trials $(TRIALS) -seed $(SEED) > results/runs.csv.tmp
	mv results/runs.csv.tmp results/runs.csv

plots:
	$(PYTHON) analyze.py

study: measure
	$(MAKE) plots

clean:
	$(RM) gossip gossip-linux
	@set -e; \
	if ! docker info >/dev/null 2>&1; then \
		echo "Docker unavailable. Skipped image and volume cleanup." >&2; \
		exit 0; \
	fi; \
	tags=$$(docker image ls --filter "reference=$(IMAGE)" --format '{{.Repository}}:{{.Tag}}'); \
	for tag in $$tags; do docker image rm "$$tag"; done; \
	dangling=$$(docker image ls -q --filter "label=$(PROJECT_LABEL)" --filter dangling=true); \
	for id in $$dangling; do docker image rm "$$id"; done; \
	volumes=$$(docker volume ls -q --filter "label=$(PROJECT_LABEL)"); \
	for volume in $$volumes; do docker volume rm "$$volume"; done
