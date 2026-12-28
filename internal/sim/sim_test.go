package sim

import (
	"flag"
	"fmt"
	"sync"
	"testing"
)

var (
	seeds = flag.Int("seeds", 200, "number of seeds per scenario")
	first = flag.Uint64("first", 0, "first seed")
	trace = flag.Bool("events", false, "print events; use with -seeds 1 -first N")
)

func scenario(seed uint64) Options {
	return Options{Seed: seed, Nodes: 3, Clients: 6, Keys: 4, Duration: 12_000}
}

var scenarios = map[string]func(uint64) Options{
	"calm": scenario,
	"lossy": func(s uint64) Options {
		o := scenario(s)
		o.LossPct, o.DupPct = 10, 10
		return o
	},
	"faults": func(s uint64) Options {
		o := scenario(s)
		o.LossPct, o.DupPct, o.FaultMs = 2, 2, 400
		return o
	},
	"five-nodes": func(s uint64) Options {
		o := scenario(s)
		o.Nodes, o.LossPct, o.DupPct, o.FaultMs = 5, 2, 2, 250
		return o
	},
	"membership": func(s uint64) Options {
		o := scenario(s)
		o.LossPct, o.DupPct, o.FaultMs, o.ChurnMs = 2, 2, 600, 400
		return o
	},
}

// TestScenarios checks linearizability, recovery and convergence across seeds.
// Replay one with: go test ./internal/sim -run 'Scenarios/faults' -first N -seeds 1 -events
func TestScenarios(t *testing.T) {
	for name, mk := range scenarios {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var sum Report
			t.Run("seeds", func(t *testing.T) {
				for i := range *seeds {
					seed := *first + uint64(i)
					t.Run(fmt.Sprint(seed), func(t *testing.T) {
						t.Parallel()
						o := mk(seed)
						if *trace {
							o.Trace = func(f string, a ...any) { fmt.Printf(f+"\n", a...) }
						}
						r, err := Run(o)
						if err != nil {
							t.Fatalf("seed %d: %v", seed, err)
						}
						mu.Lock()
						defer mu.Unlock()
						sum.Ops += r.Ops
						sum.Unknown += r.Unknown
						sum.Retries += r.Retries
						sum.Crashes += r.Crashes
						sum.Partitions += r.Partitions
						sum.Pauses += r.Pauses
						sum.DiskFaults += r.DiskFaults
						sum.Snapshots += r.Snapshots
						sum.Elections += r.Elections
						sum.Added += r.Added
						sum.Promoted += r.Promoted
						sum.Removed += r.Removed
						sum.FollowerReads += r.FollowerReads
						sum.Messages += r.Messages
						sum.Dropped += r.Dropped
					})
				}
			})
			t.Logf("%d runs: %+v", *seeds, sum)
		})
	}
}

func TestDeterminism(t *testing.T) {
	for seed := range uint64(10) {
		a, errA := Run(scenarios["membership"](seed))
		b, errB := Run(scenarios["membership"](seed))
		if a != b || errA != nil || errB != nil {
			t.Fatalf("seed %d differs between runs:\n%+v %v\n%+v %v", seed, a, errA, b, errB)
		}
	}
}

// A disk that lies about fsync breaks the assumptions durability rests on. If
// the simulator did not notice, its other results would mean little.
func TestLyingDiskIsDetected(t *testing.T) {
	for seed := range uint64(50) {
		o := scenarios["faults"](seed)
		o.LyingFS = true
		if _, err := Run(o); err != nil {
			return
		}
	}
	t.Fatal("50 runs with disks that ignore fsync all passed")
}
