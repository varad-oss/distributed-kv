# Design

## Components

```mermaid
flowchart TB
  C["client library / curl"] -->|HTTP| S
  subgraph node["One node (cmd/dkv)"]
    S["server: HTTP API"] --> N["replica.Node: event loop"]
    N --> R["raft: consensus, no I/O"]
    N --> K["kv: state machine, sessions, CAS"]
    N --> W["wal: Raft log, fsync"]
    K --> L["lsm: memtables, tables, compaction"]
    W -. "replayed after a crash" .-> L
  end
  N <-->|"transport: TCP frames"| P["other nodes"]
```

| Package | Job |
|---|---|
| `internal/raft` | Elections, replication, commit, read index, leadership transfer. Pure state machine |
| `internal/wal` | Segmented, checksummed Raft log. Tells a torn tail from corruption |
| `internal/lsm` | Storage engine: skip list memtables, block-based tables with bloom filters, leveled compaction, snapshots |
| `internal/kv` | Turns log entries into atomic batches: conditions, versions, sessions |
| `internal/replica` | `Core` joins the four above, single-threaded. `Node` runs a Core with goroutines and a clock |
| `internal/transport` | Peer messages over TCP; snapshots on separate connections |
| `internal/vfs` | File system interface, and an in-memory one that simulates power loss |
| `internal/sim`, `internal/lincheck` | Whole-cluster simulator and linearizability checker |

## A write

```mermaid
sequenceDiagram
  participant C as Client
  participant L as Leader
  participant F as Followers
  C->>L: PUT /v1/kv/k (session, seq)
  L->>L: append to log in memory
  par
    L->>L: write log, fsync
  and
    L->>F: entries
    F->>F: write log, fsync
    F->>L: acknowledged
  end
  Note over L: durable on a majority: committed
  L->>L: apply to memtable
  L->>C: 200, version = log index
  L-->>F: commit index, with the next message
```

Writes that arrive during an fsync are saved together by the next one, so
throughput grows with concurrency while latency stays near two fsyncs: one that
is already running and one of its own.

## A read

```mermaid
sequenceDiagram
  participant C as Client
  participant L as Leader
  participant F as Followers
  C->>L: GET /v1/kv/k
  L->>L: note commit index i
  L->>F: heartbeat
  F->>L: still following you
  Note over L: majority: was leader after the read began
  L->>L: wait until i is applied, take snapshot
  L->>C: value and version
```

A follower does the same with one more step: it asks the leader for `i`, waits until
it has applied that much itself, and reads its own copy.

No disk write is involved. A new leader refuses to serve reads until it has
committed an entry of its own term, because until then it cannot know how much is
committed.

## Storage

```mermaid
flowchart LR
  A["committed entry"] --> M["memtable (skip list)"]
  M -->|full| I["immutable memtables"]
  I -->|flush| L0["L0: overlapping tables"]
  L0 -->|compact| L1["L1"] --> L2["L2 ... 10x per level"]
  I -. "manifest records applied index" .-> T["log can be truncated"]
```

- The engine has no log of its own. The manifest, replaced atomically, records the
  Raft index its tables cover. Recovery loads it and replays the log from there.
- Tables hold 4 KB prefix-compressed blocks, each with a CRC32C, plus an index
  and a bloom filter.
- Reads pin a version of the table set, so compaction and snapshots never block
  them.
- The recent log kept for slow followers is limited to 32 MB (`-log-mb`) and uncommitted
  writes to 64 MB. Log not yet covered by a flush is kept as well.
- If flushing falls behind, writes slow down and then stop, so memory and L0
  stay bounded.

## Guarantees

**Consistency.** `GET`, `PUT`, `DELETE` and scans are linearizable, on every node. A scan sees one
point in time. `?consistency=stale` reads whatever the contacted node has.

**Durability.** A 200 for a write means a majority of nodes have fsynced it. It
survives any number of crashes, including all nodes losing power at once, as long as a
majority of disks survive and honour fsync. On macOS Go uses `F_FULLFSYNC`,
which reaches the medium.

**Exactly once.** With a session, a retried write takes effect once and returns
its original result, unless the session was evicted (more than 10,000 newer
ones active), in which case the server says so.

**Availability.** A cluster of 2f+1 nodes works with f down. Without a majority
it refuses both reads and writes.

## What the status codes mean for a write

| Code | Did it happen? |
|---|---|
| 200 | Yes |
| 412 | No, the version did not match |
| 307 | No, ask the leader in `Location` |
| 503, 429 | No, retry |
| 504 or connection lost | Unknown. Retry safely with the same session and sequence number |

## When things fail

| Failure | Response |
|---|---|
| Leader dies | Followers elect another after 0.5 to 1 s without heartbeats |
| Leader isolated | It steps down within an election timeout and cannot serve reads before then either, as it gets no quorum |
| Node restarts | Loads the manifest, replays the log tail, rejoins |
| Node far behind | Receives a snapshot streamed from a pinned version; the leader keeps working |
| Crash during a log write | The incomplete last record is dropped. It was never acknowledged |
| Damaged log or table | The node refuses to start, or stops, instead of serving wrong data. Replace it with a new node under a new ID |
| Disk write error | The node stops. After a failed fsync the page cache cannot be trusted, so it does not retry |

## Changing the cluster

A node is replaced while the cluster runs. Start the new one with a new ID and
`-join`, then `dkvctl remove` the old one and `dkvctl add` the new one.

- A membership is a log entry, and changes go one node at a time, so any two
  consecutive majorities share a node.
- A new node starts as a learner: it receives a snapshot and the log but has no
  vote. The leader promotes it once it has caught up.
- Each node acts on a membership as soon as it is in its log, and goes back to the
  previous one if that entry is overwritten.
- The leader refuses a removal that would leave no working majority, and IDs are
  never reused, since a wiped node has forgotten its votes.
- After the first change the stored membership wins over the `-peers` flag, so
  restarting a node with old flags is harmless.

## Security

With `-tls-cert`, `-tls-key` and `-tls-ca`, nodes demand each other's certificate
and clients use HTTPS. With `-tokens FILE`, clients need a bearer token with the
role `read`, `write` or `admin`; only `admin` can change the membership. `/healthz`
and `/readyz` stay open. `dkvctl certs` makes a CA and node certificates.

Any certificate signed by that CA can act as any node, so use the CA for nothing
else. Certificates and tokens are read at startup: rotate them with a rolling
restart. Data on disk is not encrypted.

## Limitations

- **One Raft group, no sharding.** All data is on every node, and one leader bounds
  write throughput. Splitting the key space needs many Raft groups, routing,
  rebalancing and transactions across groups: a different, much larger system.
- **Followers save the leader work but still ask it.** A follower read costs a
  message to the leader, and all the leader's reads need a quorum round.
- **Losing a majority for good** needs manual recovery, and there is no tool for it.
- **Byzantine faults** and disks that lie about fsync are out of scope. The
  simulator confirms that a lying disk does lose data.
