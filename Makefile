GO ?= $(if $(wildcard /opt/homebrew/bin/go),/opt/homebrew/bin/go,go)
PYTHON ?= python3
IMAGE := github.com/pstpn/gossip
TRIALS ?= 10
SEED ?= 42

.PHONY: build-local run-local watch test lint build run measure plots study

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

build:
	CGO_ENABLED=0 GOOS=linux $(GO) build -trimpath -o gossip-linux .
	docker build -t $(IMAGE) .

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
