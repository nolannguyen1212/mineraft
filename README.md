# mineraft

A Go implementation of the [Raft](https://raft.github.io/) consensus algorithm. Nodes talk to each other over gRPC, elect a leader, and keep it in charge with heartbeats.

<p align="center"><img src="assets/architecture.svg" width="600" alt="Raft flow: a follower times out, becomes a candidate, wins a majority and becomes leader, then sends heartbeats and entries to followers"></p>

## How it works

Every node is a follower, a candidate, or a leader. A follower waits for heartbeats from the leader. If its election timer runs out first, it becomes a candidate, moves to the next term, votes for itself, and asks the other nodes for their votes. The first candidate to collect a majority becomes the leader, and its heartbeat timer then keeps the others quiet by sending a heartbeat every few milliseconds.

Terms only grow. A node that sees a higher term steps down to follower, so an old leader gives up as soon as it hears about a newer one. Election timeouts are random, so nodes rarely start an election at the same moment and elections settle quickly.

## Requirements

| Requirement | Needed for |
| --- | --- |
| Go 1.26 or newer | `make run`, `make build` and `make test` |
| `make` | every command in this file |
| Docker with Compose, a running Docker daemon and the Docker socket at `/var/run/docker.sock` | `make ui` and `make cluster`, which build the image inside Docker |
| `golangci-lint` | `make lint` |
| `buf` | `make proto` |

## Usage

```bash
make run
```

The node listens for gRPC on `:8080`. With no peers it elects itself leader. Health check and reflection are enabled, so you can try it with `grpcurl`.

```bash
grpcurl -plaintext localhost:8080 grpc.health.v1.Health/Check
```

Configuration is through environment variables, all optional.

| Variable | Default | Description |
| --- | --- | --- |
| `NODE_ID` | random uuid | Node id, must match the id other nodes use for it |
| `ADDR` | `:8080` | gRPC listen address |
| `PEERS` | empty | Other nodes as `id=addr`, comma separated |
| `DATA_DIR` | `data` | Directory where a node saves its term and vote as `<NODE_ID>.json`, so set `NODE_ID` to keep them across restarts |
| `DEBUG_ADDR` | empty | Address of an HTTP endpoint that reports the state and recent messages of the node and accepts new peers, off when empty and without authentication |
| `ELECTION_TIMEOUT` | `300ms` | Base election timeout, randomized between `T` and `2T` |
| `HEARTBEAT_INTERVAL` | `50ms` | How often the leader sends heartbeats |
| `RPC_TIMEOUT` | `100ms` | Timeout of one call to a peer |

## Cluster in Docker

```bash
make ui
```

The first run builds the image, so it takes a little longer. This starts three nodes named `raft1`, `raft2` and `raft3` in Docker and a page at http://127.0.0.1:8090 that draws them. It shows the role of each node, the election timers, the gRPC messages between the nodes and an event log. Click a node to stop or start it, or press `+ node` to add one. `make cluster` starts only the nodes. Stop with Ctrl+C or `docker compose down` and the nodes are removed with it.

The nodes are started through the Docker socket, so anyone who can reach the page can control Docker on the machine. The page listens only on `127.0.0.1`, so do not expose its port.

## Build

```bash
make build
make test
make lint
```
