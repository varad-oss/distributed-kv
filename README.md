# distributed-kv

A replicated, linearizable key-value store in Go. Raft, the storage engine, the
network protocol and the tools that test them are written from scratch, using only the
standard library.

- **Raft**: elections with PreVote and CheckQuorum, pipelined replication,
  linearizable reads from any node, streaming snapshots, leadership transfer, and
  replacing nodes while the cluster runs.
- **LSM storage engine**: memtables, checksummed tables with bloom filters, leveled
  compaction. The Raft log doubles as its write-ahead log, so a write costs one
  fsync per node, not two.
- **Exactly-once writes** through client sessions, compare-and-swap on versions,
  consistent range scans.
- **Tested by simulation**: the real code runs on a simulated network, clock and disk
  that can lose power, and every client history is checked for linearizability.

On one laptop, with three nodes and every write fsynced on a majority: **12.5k
writes/s** and **90k to 113k linearizable reads/s** at 256 clients, and writes resume within
0.5 to 0.9 s of `kill -9` on the leader. [Method, percentiles and caveats](docs/benchmarks.md).

## Run it

Three nodes in Docker:

```bash
docker compose up --build -d --wait
```

Or without Docker (Go 1.26):

```bash
go build -o bin/ ./cmd/...
```

```bash
P="1=localhost:7001/localhost:8001,2=localhost:7002/localhost:8002,3=localhost:7003/localhost:8003"; for i in 1 2 3; do bin/dkv -id $i -peers "$P" -data "/tmp/dkv/$i" & done
```

Then talk to any node. Each one answers reads; followers redirect writes to the leader:

```bash
curl -L -X PUT -d 'hello' localhost:8001/v1/kv/greeting
```

```bash
curl -L localhost:8002/v1/kv/greeting
```

| Request | Effect |
|---|---|
| `PUT /v1/kv/{key}` | Write the body. Returns the new version, also as `ETag` |
| `PUT` with `If-Match: "42"` | Write only if the key is still at version 42 |
| `PUT` with `If-None-Match: *` | Write only if the key does not exist |
| `GET`, `DELETE /v1/kv/{key}` | Read (linearizable) or delete |
| `GET /v1/kv?prefix=a&after=k&limit=100` | Ordered scan of one snapshot |
| `POST /v1/sessions` | Start a session for safe retries |
| `GET`, `POST /v1/members`, `DELETE /v1/members/{id}` | List, add or remove nodes |
| `/v1/status`, `/metrics`, `/healthz`, `/readyz` | Node state, Prometheus metrics, probes |

Keys can be 4 KB and values 4 MB. Add `?consistency=stale` to read a node's local copy.

From Go, [`client`](client/client.go) finds the leader and retries without
applying a write twice:

```go
c := client.New("localhost:8001", "localhost:8002", "localhost:8003")
v, err := c.Put(ctx, "k", []byte("1"))
_, err = c.PutIf(ctx, "k", []byte("2"), v) // *client.VersionError if k changed
```

`bin/dkvctl` offers the same from the shell.

### Replace a node

Start the new node with a new ID, then swap it for the old one. It copies the data
and gets its vote when it has caught up:

```bash
bin/dkv -join -id 4 -peers 4=localhost:7004/localhost:8004 -data /tmp/dkv/4
```

```bash
bin/dkvctl remove 2
```

```bash
bin/dkvctl add 4 localhost:7004 localhost:8004
```

### Secure it

By default there is no encryption or authentication. `bin/dkvctl certs DIR HOST...` makes
certificates for `-tls-cert`, `-tls-key` and `-tls-ca`, and `-tokens FILE` makes clients
present a token. See [security](docs/design.md#security). With `curl`, use
`--location-trusted` so that the token survives a redirect.

## How it works

```mermaid
flowchart LR
  C[client] -->|HTTP| L[leader]
  L -->|entries| F1[follower]
  L -->|entries| F2[follower]
  subgraph node[inside each node]
    direction LR
    R[Raft core] --> W[log, fsync]
    R -->|committed| K[state machine] --> S[LSM engine]
    W -. replay .-> S
  end
```

A write is acknowledged once a majority has it on disk and the leader has applied it.
A read needs no disk write: the leader confirms with a round of heartbeats that it still
leads, and a follower asks the leader how far it must have caught up.

- [Design](docs/design.md): request paths, storage, guarantees, failure handling
- [Decisions](docs/decisions.md): what was chosen, what was rejected, and why
- [Audit](docs/audit/README.md): what was wrong with the first version of this project
- [Roadmap](docs/roadmap.md)

## Testing

| Layer | What it does | Run |
|---|---|---|
| Simulation | Clusters under crashes, partitions, pauses, message loss and failing disks, while nodes join and leave. Any failure replays from its seed | `go test ./internal/sim -seeds 1000` |
| Mutation | Puts 33 classic bugs back, one at a time (skip an fsync, count stale votes, commit by Figure 8), and checks that the tests notice | `go run ./scripts/mutate` |
| Real clusters | Sockets, files, partitions and `kill -9` of processes, with the same linearizability check | `go test -race ./test -v` |
| Unit, model, crash and fuzz | Each package by itself | `go test -race ./...` |
| Containers | Kills the leader's container and checks the data | `scripts/docker-smoke.sh` |

The last long simulations ran 5,400 clusters with faults: 7.2 million client operations
through 105,000 node crashes, 33,000 partitions and 25,000 disk errors. In 3,000 of
them nodes were also added and removed, 41,000 times in all. There was no violation.

The mutation run earned its place: it exposed three rules, including one of Raft's
election safety rules, that only lucky seeds or no test at all had covered.

## Limitations

One Raft group, so no sharding: every node holds all the data and one leader takes all
writes. There is no tool to recover from losing a majority for good. Details are in
[the design](docs/design.md#limitations). This is a project for learning and
demonstration, and has not run in production.
