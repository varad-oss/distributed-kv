# Benchmarks

Raw output is in [`results/`](results). Reproduce with `scripts/bench.sh new`,
`single`, `baseline`, `failover` or `recovery`, one at a time.

**Setup.** Apple M5 (10 cores), 16 GB, internal SSD, macOS 27.2.1, Go 1.26.6.
Three server processes and the load generator share the machine. Go's `Sync` on
macOS is `F_FULLFSYNC`, which waits for the medium: about 4 ms here. 20,000 keys
chosen uniformly, 4 seconds per workload after 1 second of warm-up. Clients send
the next request when the last is answered (closed loop).

## Three nodes, every write fsynced on a majority

Median of three runs, with the range of throughput.

| Workload | Clients | Ops/s (range) | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|---|
| Write 128 B | 1 | 112 (101–119) | 8.1 | 12.0 | 14.0 |
| | 16 | 842 (824–994) | 19.8 | 20.2 | 21.4 |
| | 64 | 3,535 (3,358–3,652) | 18.3 | 21.2 | 23.7 |
| | 256 | 12,504 (11,425–12,738) | 20.2 | 28.4 | 33.0 |
| Write 4 KB | 64 | 3,343 (3,304–3,345) | 18.9 | 24.6 | 29.3 |
| Linearizable read | 1 | 12,405 (12,393–12,556) | 0.08 | 0.10 | 0.10 |
| | 64 | 97,272 (95,826–99,420) | 0.61 | 1.16 | 1.51 |
| | 256 | 113,244 (109,631–115,250) | 2.14 | 3.94 | 5.01 |
| 95% read, 5% write | 64 | 67,516 (67,078–70,508) | 0.29 read, 12.1 write | 0.61, 16.0 | 0.91, 18.2 |
| 50% read, 50% write | 64 | 6,858 (6,459–6,940) | 0.41 read, 18.1 write | 1.08, 21.2 | 1.58, 23.3 |

Writes are bound by fsync. Latency barely moves from 16 to 256 clients while
throughput rises 15 times: that is group commit. Memory was about 300 to 380 MB per node.

### After adding membership changes and follower reads

These numbers are from before that work. Its own run is in
[`results/after-membership.txt`](results/after-membership.txt), on a busier machine: 11,693
writes/s and 95,967 reads/s at 256 clients. To tell a slowdown from noise, both versions were
then run alternately three times. Reads at 256 clients were 88k, 91k and 100k before and
89k, 92k and 98k after, so nothing was lost, but **background load alone moves reads by
about 20%**. Take 90k to 113k as the range.

Spreading reads over all three nodes gave 80k reads/s, less than the leader alone. With
every node on one machine there is no spare CPU to gain, only an extra message to pay for.
Whether it helps on separate machines was not measured. Memory was about 270 to 285 MB per
node, against 300 to 380 MB before, now that the retained log is limited by size.

## Cost of replication

One run with a single node:

| Workload | Clients | 1 node | 3 nodes |
|---|---|---|---|
| Write 128 B | 1 | 278 | 112 |
| Write 128 B | 256 | 38,352 | 12,504 |
| Linearizable read | 64 | 105,521 | 97,272 |

The write gap is exaggerated here: all three nodes share one SSD, and their full
flushes queue behind each other. With a disk per node the difference should be
nearer one network round trip. That was not measured.

## Effect of asynchronous log writes

[Decision 4](decisions.md), 64 clients, one run each, before and after:

| Workload | Inline fsync | Asynchronous |
|---|---|---|
| 95% read, 5% write | 3,734 ops/s, read p50 16.6 ms | 61,938 ops/s, read p50 0.36 ms |
| 50% read, 50% write | 2,251 ops/s | 8,911 ops/s |
| Write 128 B | 2,106 ops/s | 3,433 ops/s |

The first column used 100,000 keys and the second 20,000, with 3 and 4 seconds per
workload. The pure-read result was the same in both (87k and 86k), so the key count
is not what made the difference.

## Failure

- **Failover.** The leader was killed with `kill -9` under load five times. The longest
  time without a successful write was 518, 903, 723, 789 and 723 ms. The election
  timeout is 500 to 1,000 ms.
- **Recovery** after `kill -9`, from process start to state restored: 3.6 ms with 20,000 keys,
  14 ms with 100,000, 30 ms with 250,000 (66 MB on disk). Files were probably in
  the page cache, so a cold start would be slower.

## Storage engine alone

`go test ./internal/lsm -run '^$' -bench . -count 3`, in memory without fsync, median of
three: apply 0.79 µs, get 0.51 µs, get of a missing key 0.28 µs.

## The original implementation

Same machine and generator, a fresh cluster per workload, two runs:

| Workload | Clients | Run 1: ops/s (errors) | Run 2: ops/s (errors) |
|---|---|---|---|
| Write 128 B | 1 | 10 (2) | 99 (0) |
| | 16 | 1,651 (1,045) | 184 (0) |
| | 64 | 0 (6,435) | 234 (0) |
| | 256 | 1 (512) | 0 (16) |
| 95% read, 5% write | 64 | 406 (12,236) | 675 (10,637) |
| 50% read, 50% write | 64 | 1 (187) | 4 (197) |

No speedup is quoted, for two reasons. The original does not finish these
workloads: it fsyncs each applied entry on its event loop, heartbeats stop, and
the cluster keeps electing leaders (6 leaders and 32 candidacies in one run of about 8
seconds). And its successes mean less: it answers before replicating, so an acknowledged
write can be lost ([audit, R1](audit/README.md)). When idle it answers a single
write in 0.3 ms, which is faster than any store that waits for a disk can be.

## Limits of these numbers

One laptop, loopback network, shared SSD, a generator competing for CPU, short
runs, a data set that fits in memory. They show how the design behaves. They
do not predict production performance. A closed loop also understates tail
latency compared with requests arriving at a fixed rate.
