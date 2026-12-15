GO ?= go
PYTHON ?= python3
IMAGE := github.com/pstpn/gossip
TRIALS ?= 200
SEED ?= 42

.PHONY: build-local run-local test lint build run experiment plots study

build-local:
	$(GO) build -o gossip .

run-local: build-local
	./gossip $(ARGS)

test:
	$(GO) test ./...

lint:
	$(GO) vet ./...

build:
	CGO_ENABLED=0 GOOS=linux $(GO) build -trimpath -o gossip-linux .
	docker build -t $(IMAGE) .

run: build
	docker run --rm $(IMAGE) $(ARGS)

experiment: build-local
	mkdir -p results
	./gossip -study -trials $(TRIALS) -seed $(SEED) > results/runs.csv

plots:
	$(PYTHON) analyze.py

study: experiment
	$(MAKE) plots
