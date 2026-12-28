# Architecture decisions

Each entry gives the decision, why, and what was rejected.

## 1. Rebuild instead of repair

The [audit](audit/README.md) found faults in what is persisted, when clients are
answered and how state is locked. Those are the design, not details of it. The
old event loop also mixed timers, sockets and state, so none of the fixes could
have been tested deterministically. Kept: Go, the problem, and the overall shape.

*Rejected:* evolving the code. It would have replaced nearly every line while
still constrained by the old interfaces.

## 2. Raft as a pure state machine

`internal/raft` does no I/O, reads no clock and starts no goroutines. Messages
and ticks go in; a `Ready` listing what to send, save and apply comes out. etcd's
library uses the same shape. It is what makes decision 8 possible.

*Rejected:* a goroutine per peer with locks, as in many teaching versions. It is
shorter at first, but its bugs depend on scheduling and cannot be replayed.

## 3. The Raft log is the storage engine's WAL

A conventional stack writes everything twice: to the Raft log, then to the
engine's own WAL. Here the engine has none. Each manifest records the log index
its tables cover, and recovery replays the log from there. A write costs one
fsync per node, and there is only one log whose durability has to be right.

*Rejected:* an independent engine WAL (a second fsync), or an unsynced one (two
recovery paths that must agree).

*Cost:* the log cannot be truncated past the oldest unflushed memtable.

## 4. Log writes run beside the event loop

The first version saved the log inline. Benchmarking a mixed workload showed reads
waiting behind fsync. Now one save runs at a time on its own goroutine while the
loop keeps handling heartbeats, reads and replication. New entries collect into
the next save, which gives group commit without a timer. The leader sends entries
to followers while its own save is running, as Raft's thesis (§10.2.1) allows.

*Invariant:* anything that promises durability (vote, append reply, the leader's
own match index) waits for its save. Entries overwritten during a save must not be
marked durable by it. Both rules have mutations that check the tests notice.

*Measured:* 95/5 mixed throughput went from 3.7k to about 62k operations per
second on the same machine. See [benchmarks](benchmarks.md).

## 5. Linearizable reads by ReadIndex

The leader notes its commit index, confirms with a round of heartbeats that it
still leads, and then reads locally. Concurrent reads share a round.

*Rejected:* sending reads through the log (an fsync per read); leader leases
(faster, but correct only if clock drift is bounded, which this project cannot
verify). `?consistency=stale` is there for callers who prefer a local read.

## 6. PreVote and CheckQuorum

Without PreVote, a node returning from a partition raises the term and deposes a
healthy leader. Without CheckQuorum, an isolated leader never learns that it is
one. Together they need care: a node that hears from a live leader ignores
campaigns, except in a deliberate leadership transfer.

## 7. Exactly-once writes through sessions

If a leader fails after committing but before replying, the client cannot tell
whether its write happened. Clients register a session and number their writes.
The state machine stores the last number and result per session, in the same
atomic batch as the data, so a retry returns the original answer. The table is
bounded; the least recently used session is evicted, in log order, so every
replica evicts the same one.

*Rejected:* asking for idempotent writes, which breaks compare-and-swap.

## 8. Deterministic simulation as the main test

The real Raft, storage, log and state machine code runs with a simulated network,
clock and disk, all driven by one seed. A failure is replayed exactly by its
seed. The disk forgets unsynced writes on a crash and can tear the last one. The
clients' history is checked for linearizability. FoundationDB is the model.

*Rejected as the main tool:* random faults against real processes. That is also
done (`test/`), since it covers sockets and real files, but it runs thousands of
times fewer schedules and does not replay.

## 9. Leveled compaction

Reads touch at most one table per level below L0, and space overhead stays small.

*Rejected:* tiered compaction, which writes less but makes reads and space worse.
This store is limited by fsync, not compaction bandwidth.

## 10. Standard library only; a small binary protocol between nodes

Peers exchange length-prefixed, checksummed frames over TCP. Raft already
tolerates lost, repeated and reordered messages, so the transport needs neither
retries nor request matching. Snapshots use their own connection so they cannot
delay heartbeats.

*Rejected:* gRPC. It is a good default in production, but it brings generated
code and a large dependency for something Raft does not need.

## 11. HTTP for clients

`curl` works, versions map to `ETag` / `If-Match`, and followers redirect with 307. A status
code always says whether a write can have happened: 503 and 429 mean no, 504
means unknown.

## 12. Membership changes one node at a time

The thesis offers two methods. Changing one node at a time (§4.1) needs no special
quorum, because consecutive majorities always overlap. It has a known trap: a new
leader must commit an entry of its own term before changing anything, or two
configurations that do not overlap can both be in force. That rule has its own test
and mutation.

*Rejected:* joint consensus, which can swap several nodes in one step but needs two
majorities at once for every decision. Replacing a node takes two steps here, and
that is enough.

*Also rejected:* adding nodes as voters at once. An empty voter raises the quorum
while contributing nothing.

## 13. Follower reads through the leader's read index

A follower asks the leader for a read point, waits to apply it and answers from its
own disk. Values then leave from every node, not just the leader. The request
carries a number chosen at startup, because an answer meant for the node before it restarted
would name a point that is too old.

*Rejected:* follower leases, for the same reason as leader leases in decision 5.

## 14. Mutual TLS between nodes, tokens for clients

Nodes are few and long-lived, which suits certificates. Clients are many, and tokens
work with `curl`. Both use the standard library.

*Rejected:* client certificates signed by the same CA, since a client could then
pose as a node.
