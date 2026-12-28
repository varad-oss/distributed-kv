# Audit of the original implementation

Subject: commit `b609ec4` (still on `main` at the time of writing). Line numbers
refer to that commit.

**Confirmed** means a test or live run demonstrates it. **By reading** means the
code plainly does it but no test was written. The tests are in this directory;
to run them, check out `b609ec4` in a separate worktree, copy
`raft_repro_test.go.txt` to `internal/raft/repro_test.go` and
`storage_repro_test.go.txt` to `internal/storage/repro_test.go`, and run
`go test -race`. They assert correct behaviour, so they fail there.

## Verdict

The project had the shape of a replicated store but not its guarantees. A write
was acknowledged before any other node had it, the Raft log was never written to
disk, and the README's claims of linearizability and snapshot catch-up were not
true of the code. There were no tests. The faults were in the foundations (what
is persisted, when a client is answered, who owns which lock), so the code was
rebuilt, not patched: see [decision 1](../decisions.md).

## Critical: loses or corrupts acknowledged data

| # | Problem | Where | What happens | Fix | Evidence |
|---|---|---|---|---|---|
| R1 | Client answered before commit | `raft/raft.go:495-509` | With both followers frozen, `PUT` returned 200. After `kill -9` of the leader the key was 404. | Answer when the entry is applied | Confirmed, unit and live |
| R2 | Raft log never persisted; term and vote written without fsync | `raft/state.go:56-78` | After a full restart nodes have a term but no log. A node can acknowledge an entry, restart, and elect a leader that lacks it. | Fsync log and hard state before replying | Confirmed |
| R3 | Votes from an earlier term are counted | `raft/raft.go:256-277` | A delayed reply elects a leader without a majority: two leaders | Discard replies from other terms | Confirmed |
| R4 | Append replies from an earlier term advance `matchIndex` | `raft/raft.go:417-448` | The leader commits an entry no majority holds | Same | Confirmed |
| S1 | A flush truncates the WAL that also holds the new memtable's writes | `storage/engine.go:189-230` | 2 of 60 fsynced writes were lost in the test | A log segment per memtable, or one log truncated by index | Confirmed |
| S2 | Value length arithmetic done in `uint16` | `storage/wal.go:64,67,127` | A 70 KB value makes the node unable to start again; a 65,530-byte value panics | 32-bit lengths and size limits | Confirmed |
| S5 | SSTables are not fsynced, checksummed or created atomically | `storage/sstable.go:23-120` | The WAL is truncated while its replacement is still in the page cache | Fsync file and directory, publish through a manifest | By reading |

## High: wrong answers or unavailability

| # | Problem | Where | What happens | Fix | Evidence |
|---|---|---|---|---|---|
| R8 | A leader never notices it lost its majority, and reads are served from local state | `raft/raft.go:377-415`, `server/http.go` | An isolated leader still led after 10 election timeouts. While a new leader takes writes it can return old values, so reads are not linearizable. | CheckQuorum and ReadIndex | Leader state confirmed. A live script trying to observe a stale read did **not** reproduce it: the old leader was deposed first |
| R5 | The vote is erased on becoming follower in the same term | `raft/raft.go:196-204`, via `:325` | Breaks "one vote per term" | Clear the vote only when the term rises | Confirmed; not shown to yield two leaders by itself |
| S3 | A torn final WAL record prevents startup | `storage/wal.go:80-143` | An ordinary power cut bricks the node | Discard an incomplete tail, refuse real corruption | Confirmed |
| R10 | `InstallSnapshot` returns "not implemented"; `SnapshotThreshold` is unused | `transport/grpc_server.go:38` | The log grows in memory for ever | Implement snapshots | By reading |
| R11 | Fsync and apply run on the Raft event loop | `raft/raft.go:156-194` | Heartbeats stop during slow writes. Under load `last_applied` crept forward a few hundred entries a second while others held elections: 6 leaders and 32 candidacies in about 8 seconds, at times with two nodes both claiming to lead | Move log writes off the loop | Confirmed live |
| R6 | A single node never becomes leader | `raft/raft.go:232-277` | One-node deployments do nothing | Check for a majority after voting for oneself | Confirmed |
| R7 | `Leader()` returns whom the node voted for | `raft/raft.go:532` | Followers cannot redirect clients | Track the leader from append requests | Confirmed |
| S4 | `Restore` and a flush can deadlock | `storage/engine.go:310-352` | The node hangs | One lock order | Confirmed with a forced interleaving; latent, as `Restore` was never called |

## Medium and low

- `raft.go:437`: on a conflict `nextIndex` backs up one entry per heartbeat. *By reading.*
- `raft.go:512-558`: accessors race with the event loop. *Confirmed by `-race`.*
- `raft.go:182`: "not leader" is reported as `bytes.ErrTooLarge`. *By reading.*
- `engine.go`: no compaction, so reads slow down without bound; a failed flush
  silently stops all later ones; `bloomBitsPerKey` is stored and ignored. *By reading.*
- `transport.go:38,64`: `rpc.Dial` has no timeout. "gRPC" is `net/rpc`, and
  `proto/raft.proto` is unused. *By reading.*
- `http.go:112,204`: no body limit and no timeouts. *By reading.*

## Claims and tooling

| README said | Code did |
|---|---|
| All operations go through the Raft log | Reads never did |
| Snapshot-based catch-up | Not implemented |
| Crash recovery through WAL replay | True of the storage engine alone, not of Raft |
| Docker Compose cluster | The build context `../../` resolves outside the repository, and the image has Go 1.22 while `go.mod` needs 1.26 |
| Chaos testing | `chaos.sh:37` greps for `"role"`; the API emits `"state"`, so it never finds the leader |

## What was sound

The choice of problem, the package split, the skip list and bloom filter, and the
§5.4.2 commit rule. Raft, an LSM tree and an HTTP API remain the design.
