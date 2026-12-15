GO ?= $(if $(wildcard /opt/homebrew/bin/go),/opt/homebrew/bin/go,go)
PYTHON ?= python3
IMAGE := github.com/pstpn/gossip
TRIALS ?= 10
SEED ?= 42

.PHONY: build-local run-local test lint build run experiment plots study

build-local:
	$(GO) build -o gossip .

run-local: build-local
	./gossip $(if $(ARGS),$(ARGS),-protocol push)

test:
	$(GO) test ./...

lint:
	$(GO) vet ./...

build:
	CGO_ENABLED=0 GOOS=linux $(GO) build -trimpath -o gossip-linux .
	docker build -t $(IMAGE) .

run: build
	docker run --rm --network none $(IMAGE) $(ARGS)

experiment: build
	mkdir -p results
	docker run --rm --network none $(IMAGE) -study -trials $(TRIALS) -seed $(SEED) > results/runs.csv.tmp
	mv results/runs.csv.tmp results/runs.csv

plots:
	$(PYTHON) analyze.py

study: experiment
	$(MAKE) plots
