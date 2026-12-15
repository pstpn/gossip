# gossip

UDP dissemination benchmark for single cast, multicast, broadcast, push, pull and push-pull.

## Architecture

As in [raft](https://github.com/pstpn/raft), each node runs as a separate Go process.
A controller starts the workers, gives the payload to node 0 and checks delivery hashes.
Peers exchange UDP datagrams directly over Linux loopback inside one isolated container.
Multicast uses IPv4 groups and broadcast uses `127.255.255.255`.

## Run

Requires Go 1.21+, Make and Docker. On macOS use a recent Go release and run broadcast in Docker.

```sh
make test lint
make run                                     # all six protocols, 128 nodes
make run ARGS="-nodes 200 -loss 0.2 -failed 40 -protocol push-pull"
make run-local ARGS="-protocol push -fanout 4"
```

## Measurements

[Summary](results/summary.csv) · [Raw CSV](results/runs.csv.gz) · [Loss](results/loss.png) · [Failures](results/failures.png) · [Fanout](results/fanout.png)

Times are measured in milliseconds from the scheduled start. Offline nodes have no socket.
Active nodes discard incoming packets with probability `-loss`. A time of `-1` means the
threshold was missed. Medians include successful trials only.

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
make study PYTHON=.venv/bin/python
```
