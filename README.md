# gossip

A study of UDP dissemination using single cast, multicast, broadcast, push, pull and push-pull.

![make watch showing Push reaching all 112 active nodes with 16 offline and 20% packet loss](demo/watch.gif)

## Architecture

As in [raft](https://github.com/pstpn/raft), each node runs as a separate Go process.
One isolated Linux container hosts the controller and all workers. The controller
uses JSON pipes for coordination. Only node 0 receives the initial payload from
the controller. All peer traffic uses UDP over the Linux loopback interface.

```mermaid
flowchart TD
    C[Controller] -->|Start time and payload| S[Node 0]
    C -->|Start time| P[Peer processes]
    S ==>|UDP data| P
    P -.->|Timestamps and hashes| C
    C --> R[CSV or live map]
```

### Message exchange

Single cast sends one datagram per peer, multicast one per IPv4 group and broadcast
one to `127.255.255.255`. In push-pull, informed peers can also answer requests.

```mermaid
sequenceDiagram
    participant S as Node 0
    participant A as Peer A
    participant B as Peer B
    S->>A: Push data
    S-xB: Dropped datagram
    B->>A: Pull request
    A->>B: Reply with data
    Note over B: Record first delivery
```

## Run

Requires Go 1.21+, Make and Docker. On macOS use a recent Go release and run broadcast in Docker.
Use [golangci-lint v2](https://golangci-lint.run/) for `make lint` and `make fmt`.

```sh
make test lint
make run                                     # all six protocols, 128 nodes
make run ARGS="-nodes 200 -loss 0.2 -failed 40 -protocol push-pull"
make run-local ARGS="-protocol push -fanout 4"
make watch                                   # live UDP map, 500 ms between sends
make watch ARGS="-protocol push-pull -isolate"
make clean                                   # remove project binaries, images and volumes
```

The map shows the source (`S`), delivery (`#`), waiting (`.`), a drop while waiting (`!`)
and offline nodes (`x`). With `-isolate`, only peers can forward data after the first sweep.

`make clean` removes both binaries, all `github.com/pstpn/gossip` tags, and dangling images
and volumes labeled `io.github.pstpn.project=gossip`. The current setup creates no volumes.

## Measurements

[Summary](results/summary.csv) · [Raw CSV](results/runs.csv.gz) · [Loss](results/loss.png) · [Failures](results/failures.png) · [Fanout](results/fanout.png)

Times are measured in milliseconds from the scheduled start. Offline nodes have no socket.
Active nodes discard incoming packets with probability `-loss`. A time of `-1` means the
threshold was missed. Medians include successful trials only.

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
make plots PYTHON=.venv/bin/python           # redraw from saved measurements
make study PYTHON=.venv/bin/python           # run a new study and redraw
```
