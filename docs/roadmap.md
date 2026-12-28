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

## Next, in order of value

1. **Membership changes** (one server at a time), so a dead node can be replaced
   without stopping the cluster.
2. **TLS and authentication** between peers and for clients.
3. **Follower reads**: a follower asks the leader for a read index and serves the
   data itself, which spreads read load.
4. **Sharding** over many Raft groups, the only way past one leader's throughput.
   This is a different and much larger project.
