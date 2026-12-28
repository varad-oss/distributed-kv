# Roadmap

How the rebuild was ordered, what had to be true before moving on, and what
would come next.

| # | Milestone | Code | Needed | Accepted when |
|---|---|---|---|---|
| 1 | Storage: file system layer, LSM engine, Raft log | `internal/vfs`, `lsm`, `wal` | – | Random crashes with lost and torn writes recover to a state consistent with what was synced |
| 2 | Consensus core | `internal/raft` | – | Safety invariants hold after every step of random schedules; directed tests for known traps |
| 3 | State machine, replica, simulator, checker, mutations | `internal/kv`, `replica`, `sim`, `lincheck`, `scripts/mutate` | 1, 2 | Simulated histories are linearizable; every seeded bug is caught |
| 4 | Node, transport, API, client, commands | `internal/transport`, `server`, `client`, `cmd` | 3 | Real clusters stay linearizable through kills and partitions |
| 5 | Measurement | `cmd/dkv-bench`, `scripts/bench.sh` | 4 | Reproducible numbers, including the original's |
| 6 | Packaging and documentation | `Dockerfile`, `compose.yaml`, CI, `docs/` | 4 | A fresh clone starts a cluster with one command |
| 7 | Membership changes, follower reads, TLS and tokens, log memory limit | `internal/raft/membership.go`, `certs`, `server/auth.go` | 1–6 | Simulated clusters stay linearizable while nodes join and leave under faults; every original node can be replaced during writes |

## Next

1. **Recovery from a lost majority**: a tool that forces a new membership from one
   surviving node, stating what may be lost.
2. **Backups**: export a snapshot and start a cluster from it.
3. **Sharding** over many Raft groups, the only way past one leader's write
   throughput. This is a different and much larger project.
