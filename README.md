<h1 align="center">distributed-kv</h1>

<p align="center">
  <b>A replicated key-value store in Go that keeps every acknowledged write when nodes crash,<br/>
  with Raft, the storage engine and the tools that test them written from scratch.</b>
</p>

<p align="center">
  <a href="https://github.com/varad-oss/distributed-kv/actions/workflows/ci.yml"><img src="https://github.com/varad-oss/distributed-kv/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white" alt="Go 1.26">
  <img src="https://img.shields.io/badge/dependencies-none-brightgreen" alt="No dependencies">
  <img src="https://img.shields.io/badge/consistency-linearizable-6f42c1" alt="Linearizable">
  <img src="https://img.shields.io/badge/mutations%20caught-33%2F33-success" alt="33 of 33 mutations caught">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-lightgrey" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#results">Results</a> · <a href="#quickstart">Quickstart</a> · <a href="#how-it-works">How it works</a> ·
  <a href="docs/design.md">Design</a> · <a href="docs/decisions.md">Decisions</a> · <a href="docs/benchmarks.md">Benchmarks</a>
</p>

<p align="center">
  <img src="docs/images/failover.svg" width="720" alt="Terminal: a write is acknowledged, the leader is killed with kill -9, the next write succeeds after 0.74 s, and the earlier value is still there">
  <br/><sub>A real run of <a href="scripts/demo.sh"><code>scripts/demo.sh</code></a>: the leader is killed with <code>kill -9</code>, another node takes over, and no data is lost.</sub>
</p>

## Why

A replicated store is easy to demo and hard to get right. The bugs that lose data often need a crash, a partition or a
slow disk at just the wrong moment, so ordinary tests pass while the store is broken. The first version of this project was
like that: it answered clients before replicating, and could lose writes it had acknowledged
([audit](docs/audit/README.md)). This version is built so that:

1. **an acknowledged write is durable**: it is on disk on a majority of nodes before the client hears back;
2. **every node gives the latest value**: reads are linearizable, on followers too;
3. **failures can be replayed**: the real code runs on a simulated network, clock and disk, and one seed
   reproduces any failure exactly;
4. **the tests are tested**: 33 classic consensus and storage bugs are put back one at a time, and each must be caught.

## Results

**Correctness**

| Check | Scale | Result |
|---|---|---|
| Simulated clusters with crashes, partitions and disk errors | 5,400 clusters, 7.2M operations, 105,000 node crashes | **0 violations** |
| Nodes added and removed during those faults | 3,000 of the clusters, 41,000 changes | **0 violations** |
| Known bugs put back into the code | 33 | **33 caught** |
| Real processes killed with `kill -9` during writes | 2,730 acknowledged writes in one run | **0 lost** |

**Performance**: three nodes and the load generator on one Apple M5 laptop, every write fsynced on a majority.

| Workload | Clients | Throughput | p50 | p99 |
|---|---|---|---|---|
| Write, 128 B | 256 | **12,504/s** | 20.2 ms | 33.0 ms |
| Write, 4 KB | 64 | 3,343/s | 18.9 ms | 29.3 ms |
| Linearizable read | 256 | **90,000 to 113,000/s** | 2.1 ms | 5.0 ms |
| Leader killed with `kill -9` | | writes resume in **0.5 to 0.9 s** | | |

Writes and read latencies are medians of three runs. Method, all workloads and raw output:
[docs/benchmarks.md](docs/benchmarks.md) · [`docs/results/`](docs/results).

**What it shows**
- **Writes are limited by the disk, and batching hides it.** From 16 to 256 clients, throughput rises 15 times while
  p50 latency stays near 20 ms, because concurrent writes share an fsync.
- **Moving fsync off the main loop mattered most.** In a mix of 95% reads and 5% writes, throughput went from 3,700 to
  62,000 operations per second once reads stopped waiting for the disk ([decision 4](docs/decisions.md)).
- **Reading from followers doesn't help on one machine**: 80,000/s across all nodes, against 96,000/s from the leader
  in the same run. It may help on separate machines; that isn't measured.
- **Background load alone moves reads by about 20%**, which is why they are given as a range.

These are laptop numbers over loopback with a shared SSD. They show how the design behaves, not what production would do.

## How it works

```mermaid
flowchart TB
  C[client] -->|HTTP| R
  subgraph L[leader]
    R[Raft core] -->|every entry| W[(log, fsync)]
    R -->|once a majority has it| K[state machine]
    K --> S[(LSM engine)]
    W -. replay after a crash .-> S
  end
  R <-->|entries and acknowledgements| F[two followers, built the same way]
```

- **Raft as a pure function.** [`internal/raft`](internal/raft/raft.go) does no I/O and reads no clock: messages and
  ticks go in, messages and entries come out. That is what lets the simulator run the real code. It has PreVote,
  CheckQuorum, pipelined replication, streaming snapshots and leadership transfer.
- **One fsync per write per node.** The Raft log is also the storage engine's write-ahead log, so nothing is
  written to a log twice. [`internal/lsm`](internal/lsm/db.go) adds memtables, checksummed tables, bloom filters and
  leveled compaction.
- **Reads without disk writes.** The leader confirms with a round of heartbeats that it still leads. A follower asks
  the leader how far it must have caught up, waits until it has, and answers from its own copy.
- **Retries that apply once.** Client sessions deduplicate retried writes, and compare-and-swap works on versions.
- **Nodes can be replaced while it runs.** A new node first copies the data without a vote, and gets one when it has
  caught up. Changes go one node at a time, so two majorities can never disagree.

Details: [docs/design.md](docs/design.md) (request paths, storage, guarantees, failure handling) ·
[docs/decisions.md](docs/decisions.md) (what was chosen, what was rejected, and why).

## Quickstart

With Docker:

```bash
git clone https://github.com/varad-oss/distributed-kv.git && cd distributed-kv
docker compose up --build -d --wait
```

Then talk to any node. Each one answers reads; followers redirect writes to the leader:

```bash
curl -L -X PUT -d 'hello' localhost:8001/v1/kv/greeting
curl -L localhost:8002/v1/kv/greeting
```

Without Docker (Go 1.26), `scripts/demo.sh` runs the failover shown above. To keep a cluster running:

```bash
go build -o bin/ ./cmd/...
P="1=localhost:7001/localhost:8001,2=localhost:7002/localhost:8002,3=localhost:7003/localhost:8003"
for i in 1 2 3; do bin/dkv -id $i -peers "$P" -data "/tmp/dkv/$i" & done
```

`bin/dkvctl` is the command-line client. From Go, [`client`](client/client.go) finds the leader and retries without
applying a write twice:

```go
c := client.New("localhost:8001", "localhost:8002", "localhost:8003")
v, err := c.Put(ctx, "k", []byte("1"))
_, err = c.PutIf(ctx, "k", []byte("2"), v) // *client.VersionError if k changed
```

## API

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

Keys can be 4 KB and values 4 MB. Add `?consistency=stale` to read a node's local copy without asking the leader.

**Replace a node.** Start the new one with a new ID, then swap it for the old one:

```bash
bin/dkv -join -id 4 -peers 4=localhost:7004/localhost:8004 -data /tmp/dkv/4 &
bin/dkvctl remove 2
bin/dkvctl add 4 localhost:7004 localhost:8004
```

**Secure it.** Encryption and authentication are off by default. `bin/dkvctl certs DIR HOST...` makes certificates for
`-tls-cert`, `-tls-key` and `-tls-ca`, and `-tokens FILE` requires a read, write or admin token from clients. With
`curl`, use `--location-trusted` so that the token survives a redirect. See [security](docs/design.md#security).

## Reproducing the numbers

| Command | What it does |
|---|---|
| `scripts/demo.sh` | Kills the leader of a real cluster and checks the data; takes seconds |
| `go test -race ./...` | Unit, model, crash and simulation tests, and real clusters under partitions and `kill -9` |
| `go test ./internal/sim -seeds 1000` | Longer simulation. A failure prints the seed that replays it |
| `go run ./scripts/mutate` | Puts the 33 bugs back one at a time; about 13 minutes in CI |
| `scripts/bench.sh new` | The three-node benchmark; also `single`, `baseline`, `failover` and `recovery` |
| `scripts/docker-smoke.sh` | Kills the leader's container and checks the data |

CI runs the tests, the simulator, the fuzzers, the mutations and the Docker build on every push. The mutation run
earned its place: it exposed three rules, one of them a Raft election safety rule, that only lucky seeds or no test
at all had covered.

## Project structure

```
cmd/            dkv (server) · dkvctl (command line) · dkv-bench (load generator)
client/         Go client: finds the leader, retries safely
internal/
  raft/         consensus core and membership changes, no I/O
  lsm/, wal/    storage engine and the Raft log
  kv/           state machine: versions, sessions, compare-and-swap
  replica/      connects Raft, storage and the network
  server/       HTTP API and tokens          transport/  TCP between nodes
  sim/          deterministic simulator      lincheck/   linearizability checker
  vfs/          real disk, and one that can lose power
  certs/, metrics/
test/           real clusters: sockets, files, partitions, kill -9
scripts/        demo, benchmarks, mutations, Docker smoke test
docs/           design, decisions, benchmarks with raw results, audit, roadmap
```

## Limitations

- **One Raft group, no sharding.** Every node holds all the data and one leader takes all writes.
- **Losing a majority of nodes for good** needs manual recovery, and there is no tool for it yet.
- **Data on disk is not encrypted**, and any certificate from the cluster's CA can act as any node.
- **Not used in production.** It is a project for learning and demonstration.

More in [the design](docs/design.md#limitations).

## Roadmap

- A tool that restores a cluster from one surviving node and states what may be lost.
- Backups: export a snapshot and start a cluster from it.
- Sharding over many Raft groups, the only way past one leader's write throughput.

## Credits

Built by Varad Rajiv Pandare.

Ideas drawn from the [Raft paper](https://raft.github.io/raft.pdf) and Diego Ongaro's
[thesis](https://github.com/ongardie/dissertation) (consensus, membership changes, ReadIndex),
[etcd's Raft library](https://github.com/etcd-io/raft) (a consensus core without I/O),
[LevelDB](https://github.com/google/leveldb) (leveled compaction), and
[FoundationDB](https://apple.github.io/foundationdb/testing.html) (deterministic simulation).

## License

[MIT](LICENSE)
