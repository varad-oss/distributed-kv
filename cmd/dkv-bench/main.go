// Command dkv-bench is a closed-loop load generator: each client sends its
// next request when the previous one is answered. Latency therefore excludes
// any time a request would have queued in an open system, so read percentiles
// together with the client count.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const loaders = 256 // workers for -load

type result struct {
	Name       string  `json:"name"`
	Clients    int     `json:"clients"`
	ReadPct    int     `json:"read_pct"`
	ValueBytes int     `json:"value_bytes"`
	Seconds    float64 `json:"seconds"`
	Ops        int     `json:"ops"`
	Errors     int64   `json:"errors"`
	OpsPerSec  float64 `json:"ops_per_sec"`
	ReadMs     *pct    `json:"read_ms,omitempty"`
	WriteMs    *pct    `json:"write_ms,omitempty"`
	MaxGapMs   float64 `json:"max_gap_ms"` // longest time without any success
}

type pct struct{ P50, P95, P99, Max float64 }

func percentiles(d []time.Duration) *pct {
	if len(d) == 0 {
		return nil
	}
	slices.Sort(d)
	at := func(q float64) float64 { return float64(d[int(q*float64(len(d)-1))].Microseconds()) / 1000 }
	return &pct{at(.50), at(.95), at(.99), at(1)}
}

type target struct {
	endpoints []string
	legacy    bool // the original implementation's API
	leader    atomic.Pointer[string]
	http      *http.Client

	mu     sync.Mutex // one leader lookup at a time
	lookup time.Time
}

func (t *target) url(host, key string) string {
	path := "/v1/kv/"
	if t.legacy {
		path = "/kv/"
	}
	return "http://" + host + path + key
}

// refind looks the leader up again, for all clients at once and not too often.
func (t *target) refind() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if time.Since(t.lookup) > 10*time.Millisecond {
		t.find()
		t.lookup = time.Now()
	}
}

func (t *target) find() bool {
	path, want := "/v1/status", `"role":"leader"`
	if t.legacy {
		path, want = "/cluster/status", `"state":"Leader"`
	}
	c := http.Client{Transport: t.http.Transport, Timeout: 300 * time.Millisecond}
	for _, e := range t.endpoints {
		resp, err := c.Get("http://" + e + path)
		if err != nil {
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if strings.Contains(string(b), want) {
			t.leader.Store(&e)
			return true
		}
	}
	return false
}

func (t *target) do(host, method, key string, body []byte) bool {
	if host == "" {
		host = *t.leader.Load()
	}
	req, _ := http.NewRequest(method, t.url(host, key), bytes.NewReader(body))
	resp, err := t.http.Do(req)
	if err != nil {
		return false
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func main() {
	endpoints := flag.String("endpoints", "localhost:8001,localhost:8002,localhost:8003", "nodes")
	legacy := flag.Bool("legacy", false, "use the original implementation's API")
	name := flag.String("name", "", "label for the result")
	clients := flag.Int("clients", 64, "concurrent clients")
	readPct := flag.Int("reads", 0, "percentage of operations that are reads")
	keys := flag.Int("keys", 100_000, "key space; keys are chosen uniformly")
	size := flag.Int("value", 128, "value size in bytes")
	dur := flag.Duration("duration", 5*time.Second, "measured time, after a one second warm-up")
	spread := flag.Bool("spread", false, "send reads to all nodes instead of the leader")
	load := flag.Bool("load", false, "write every key once first")
	asJSON := flag.Bool("json", false, "print one JSON object")
	flag.Parse()

	// Pool enough connections for every worker. Too few, and each request opens a
	// new one until the machine runs out of ports.
	tr := &http.Transport{MaxIdleConnsPerHost: max(*clients, loaders) + 8, DisableCompression: true}
	t := &target{endpoints: strings.Split(*endpoints, ","), legacy: *legacy, http: &http.Client{Transport: tr, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	for i := 0; !t.find(); i++ {
		if i > 100 {
			fmt.Fprintln(os.Stderr, "dkv-bench: no leader")
			os.Exit(1)
		}
		time.Sleep(100 * time.Millisecond)
	}
	val := bytes.Repeat([]byte("v"), *size)
	key := func(i int) string { return fmt.Sprintf("key%09d", i) }

	if *load {
		var next atomic.Int64
		var wg sync.WaitGroup
		for range loaders {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := int(next.Add(1)) - 1; i < *keys; i = int(next.Add(1)) - 1 {
					for !t.do("", "PUT", key(i), val) {
						time.Sleep(10 * time.Millisecond)
						t.refind()
					}
				}
			}()
		}
		wg.Wait()
	}

	var errs, lastOK, maxGap atomic.Int64
	reads, writes := make([][]time.Duration, *clients), make([][]time.Duration, *clients)
	var wg sync.WaitGroup
	start := time.Now().Add(time.Second)
	end := start.Add(*dur)
	for c := range *clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(c), 1))
			for {
				k, read := key(rng.IntN(*keys)), rng.IntN(100) < *readPct
				host, method, body := "", "PUT", val
				if read {
					method, body = "GET", nil
					if *spread {
						host = t.endpoints[c%len(t.endpoints)]
					}
				}
				t0 := time.Now()
				if t0.After(end) {
					return
				}
				ok := t.do(host, method, k, body)
				t1 := time.Now()
				if t0.Before(start) {
					continue
				}
				if !ok {
					errs.Add(1)
					time.Sleep(2 * time.Millisecond)
					t.refind()
					continue
				}
				if prev := lastOK.Swap(t1.UnixNano()); prev != 0 {
					for g := maxGap.Load(); t1.UnixNano()-prev > g && !maxGap.CompareAndSwap(g, t1.UnixNano()-prev); g = maxGap.Load() {
					}
				}
				if read {
					reads[c] = append(reads[c], t1.Sub(t0))
				} else {
					writes[c] = append(writes[c], t1.Sub(t0))
				}
			}
		}()
	}
	wg.Wait()
	r, w := slices.Concat(reads...), slices.Concat(writes...)
	res := result{Name: *name, Clients: *clients, ReadPct: *readPct, ValueBytes: *size, Seconds: dur.Seconds(),
		Ops: len(r) + len(w), Errors: errs.Load(), OpsPerSec: float64(len(r)+len(w)) / dur.Seconds(),
		ReadMs: percentiles(r), WriteMs: percentiles(w), MaxGapMs: float64(maxGap.Load()) / 1e6}
	if *asJSON {
		json.NewEncoder(os.Stdout).Encode(res)
		return
	}
	fmt.Printf("%-22s clients=%-4d %9.0f ops/s  errors=%d  max gap %.0f ms\n", res.Name, res.Clients, res.OpsPerSec, res.Errors, res.MaxGapMs)
	for _, x := range []struct {
		n string
		p *pct
	}{{"read", res.ReadMs}, {"write", res.WriteMs}} {
		if x.p != nil {
			fmt.Printf("  %-5s p50 %7.2f ms  p95 %7.2f ms  p99 %7.2f ms  max %7.2f ms\n", x.n, x.p.P50, x.p.P95, x.p.P99, x.p.Max)
		}
	}
}
