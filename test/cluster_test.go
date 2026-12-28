// Package test exercises whole clusters over real sockets, disks and clocks.
package test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/varad-oss/distributed-kv/client"
	"github.com/varad-oss/distributed-kv/internal/lincheck"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/metrics"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/replica"
	"github.com/varad-oss/distributed-kv/internal/server"
	"github.com/varad-oss/distributed-kv/internal/transport"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// cluster runs nodes in this process, each with its own directory and ports.
type cluster struct {
	t     *testing.T
	raft  map[uint64]string
	http  map[uint64]string
	dirs  map[uint64]string
	tune  func(*replica.Config)
	mu    sync.Mutex
	nodes map[uint64]*member
	joins map[uint64]bool // started empty
}

type member struct {
	node *replica.Node
	net  *transport.TCP
	http *httptest.Server
}

var lastPort atomic.Int64

func init() { lastPort.Store(20000 + rand.Int64N(10000)) }

// freeAddr returns an address that stays free until a node listens on it, also
// while that node restarts. A port chosen by the system would not: it could be
// given to an outgoing connection of another test in the meantime. Those use
// ports from 32768 on Linux and 49152 on macOS, so stay below, and never hand
// out the same port twice.
func freeAddr(t *testing.T) string {
	for {
		port := lastPort.Add(1)
		if port >= 32768 {
			t.Fatal("no free port")
		}
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		// Dial rather than listen: see retryBusy.
		c, err := net.Dial("tcp", addr)
		if errors.Is(err, syscall.ECONNREFUSED) {
			return addr
		}
		if err == nil {
			c.Close()
		}
	}
}

// retryBusy calls listen until the port is free. Other tests start processes,
// and between fork and exec a child holds a copy of every open socket, so the
// port of a listener that was just closed can stay busy for a moment.
func retryBusy[T any](t *testing.T, listen func() (T, error)) T {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		l, err := listen()
		if err == nil {
			return l
		}
		if !errors.Is(err, syscall.EADDRINUSE) || time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func newCluster(t *testing.T, n int, tune func(*replica.Config)) *cluster {
	c := &cluster{t: t, raft: map[uint64]string{}, http: map[uint64]string{}, dirs: map[uint64]string{}, nodes: map[uint64]*member{}, joins: map[uint64]bool{}, tune: tune}
	for i := uint64(1); i <= uint64(n); i++ {
		c.raft[i], c.http[i], c.dirs[i] = freeAddr(t), freeAddr(t), t.TempDir()
	}
	for i := range c.raft {
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.raft {
			c.kill(i)
		}
	})
	return c
}

func (c *cluster) start(id uint64) {
	c.t.Helper()
	log := slog.New(slog.DiscardHandler)
	cfg := replica.Config{ID: id, FS: vfs.OS{}, Dir: c.dirs[id], Seed: rand.Uint64()}
	for p, a := range c.raft {
		if !c.joins[id] && !c.joins[p] {
			cfg.Members = append(cfg.Members, raft.Member{ID: p, Addr: server.JoinAddr(a, c.http[p])})
		}
	}
	if c.tune != nil {
		c.tune(&cfg)
	}
	tr := retryBusy(c.t, func() (*transport.TCP, error) {
		return transport.Listen(transport.Config{Cluster: "test", ID: id, Listen: c.raft[id], Advertise: c.raft[id], Log: log})
	})
	node, err := replica.Start(cfg, 20*time.Millisecond, tr)
	if err != nil {
		c.t.Fatal(err)
	}
	tr.Serve(node)
	h := httptest.NewUnstartedServer(server.New(node, server.Options{Timeout: 2 * time.Second, Registry: &metrics.Registry{}, Log: log}))
	h.Listener.Close()
	h.Listener = retryBusy(c.t, func() (net.Listener, error) { return net.Listen("tcp", c.http[id]) })
	h.Start()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodes[id] = &member{node, tr, h}
}

// kill stops a node without any hand-over.
func (c *cluster) kill(id uint64) {
	c.mu.Lock()
	m := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if m != nil {
		m.net.Close()
		m.node.Stop()
		m.http.CloseClientConnections()
		m.http.Close()
	}
}

func (c *cluster) leader() uint64 {
	c.t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		c.mu.Lock()
		var id, term uint64
		for i, m := range c.nodes {
			if st := m.node.Status(); st.Role == raft.Leader && st.Term > term {
				id, term = i, st.Term
			}
		}
		c.mu.Unlock()
		if id != 0 {
			return id
		}
	}
	c.t.Fatal("no leader")
	return 0
}

func (c *cluster) isolate(id uint64, cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for p, m := range c.nodes {
		if p == id {
			for q := range c.raft {
				if q != id {
					m.net.Block(q, cut)
				}
			}
		} else {
			m.net.Block(id, cut)
		}
	}
}

func (c *cluster) client() *client.Client { return c.clientWith(client.Config{}) }

func (c *cluster) clientWith(cfg client.Config) *client.Client {
	for _, a := range c.http {
		cfg.Endpoints = append(cfg.Endpoints, a)
	}
	return client.NewWithConfig(cfg)
}

func ctx(t *testing.T, d time.Duration) context.Context {
	c, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return c
}

func TestHTTPAPI(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, nil)
	l := c.leader()
	base := "http://" + c.http[l]
	call := func(method, path, body string, h ...string) (int, string, http.Header) {
		t.Helper()
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		for i := 0; i < len(h); i += 2 {
			req.Header.Set(h[i], h[i+1])
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), resp.Header
	}
	expect := func(want int, method, path, body string, h ...string) (string, http.Header) {
		t.Helper()
		got, b, hd := call(method, path, body, h...)
		if got != want {
			t.Fatalf("%s %.40s: HTTP %d, want %d: %.200s", method, path, got, want, b)
		}
		return b, hd
	}
	expect(404, "GET", "/v1/kv/a", "")
	_, h := expect(200, "PUT", "/v1/kv/a", "1")
	b, h2 := expect(200, "GET", "/v1/kv/a", "")
	if b != "1" || h.Get("ETag") != h2.Get("ETag") {
		t.Fatalf("got %q, etags %s %s", b, h.Get("ETag"), h2.Get("ETag"))
	}
	expect(412, "PUT", "/v1/kv/a", "2", "If-None-Match", "*")
	expect(200, "PUT", "/v1/kv/a", "2", "If-Match", h.Get("ETag"))
	expect(412, "DELETE", "/v1/kv/a", "", "If-Match", h.Get("ETag"))
	expect(400, "PUT", "/v1/kv/a", "2", "If-Match", "zzz")
	expect(200, "DELETE", "/v1/kv/a", "")
	expect(404, "GET", "/v1/kv/a", "")
	expect(400, "GET", "/v1/kv/", "")
	expect(400, "PUT", "/v1/kv/"+strings.Repeat("k", 5000), "")
	expect(413, "PUT", "/v1/kv/big", strings.Repeat("v", 4<<20+1))
	expect(405, "POST", "/v1/kv/a", "")
	expect(410, "PUT", "/v1/kv/a", "", "X-Dkv-Session", "999999", "X-Dkv-Seq", "1")
	// Values around the size that corrupted the original implementation's WAL.
	for _, n := range []int{0, 1, 65_530, 65_536, 70_000, 4 << 20} {
		v := strings.Repeat("v", n)
		expect(200, "PUT", "/v1/kv/size", v)
		if got, _ := expect(200, "GET", "/v1/kv/size", ""); got != v {
			t.Fatalf("%d-byte value came back as %d bytes", n, len(got))
		}
	}
	// Awkward keys, through the client so that its escaping is tested too.
	cl := c.client()
	for _, k := range []string{"a/b", "a//b", "../x", "sp ace", "q?x=1&y", "%41", "+", "ü/✓"} {
		if _, err := cl.Put(ctx(t, 10*time.Second), k, []byte(k)); err != nil {
			t.Fatalf("put %q: %v", k, err)
		}
		if it, err := cl.Get(ctx(t, 10*time.Second), k); err != nil || string(it.Value) != k {
			t.Fatalf("get %q: %q %v", k, it.Value, err)
		}
	}
	items, more, err := cl.Scan(ctx(t, 10*time.Second), "a/", "", 1)
	if err != nil || len(items) != 1 || !more || items[0].Key != "a//b" {
		t.Fatalf("scan: %v %v %v", items, more, err)
	}
	// Followers redirect writes, and http.Client follows, body included. They
	// answer reads themselves.
	for id, a := range c.http {
		if id != l {
			base = "http://" + a
			expect(200, "PUT", "/v1/kv/via-follower", "x")
			noRedirect := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			resp, err := noRedirect.Get(base + "/v1/kv/via-follower")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("follower answered a read with %d", resp.StatusCode)
			}
		}
	}
	m, _ := expect(200, "GET", "/metrics", "")
	if !strings.Contains(m, `dkv_responses_total{outcome="redirect"}`) {
		t.Fatal("metrics missing")
	}
	var st struct{ Role string }
	b, _ = expect(200, "GET", "/v1/status", "")
	if json.Unmarshal([]byte(b), &st) != nil || st.Role == "" {
		t.Fatalf("status: %s", b)
	}
	expect(200, "GET", "/readyz", "")
}

// TestLinearizableUnderFaults records what concurrent clients see while nodes
// are killed and partitioned, and checks the history.
func TestLinearizableUnderFaults(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, func(cfg *replica.Config) {
		// Small limits, so that restarted nodes need snapshots.
		cfg.Store = lsm.Options{MemtableSize: 16 << 10, L1Size: 64 << 10, TableSize: 16 << 10}
		cfg.RetainEntries, cfg.FlushEntries, cfg.SegmentSize = 50, 200, 32<<10
	})
	c.leader()
	const run = 10 * time.Second
	start := time.Now()
	var mu sync.Mutex
	var history []lincheck.Op
	var nextVal atomic.Int64
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := c.clientWith(client.Config{SpreadReads: w%2 == 0})
			rng := rand.New(rand.NewPCG(uint64(w), 5))
			seen := map[string]client.Item{}
			for time.Since(start) < run {
				op := lincheck.Op{Client: w, Key: fmt.Sprintf("k%d", rng.IntN(12)), Arg: nextVal.Add(1), OK: true}
				val := []byte(strconv.FormatInt(op.Arg, 10) + strings.Repeat(" ", rng.IntN(300)))
				cx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				var err error
				op.Call = int64(time.Since(start))
				switch rng.IntN(5) {
				case 0, 1:
					op.Kind = lincheck.Read
					var it client.Item
					it, err = cl.Get(cx, op.Key)
					if errors.Is(err, client.ErrNotFound) {
						err = nil
						delete(seen, op.Key)
					} else if err == nil {
						op.Out, _ = strconv.ParseInt(strings.TrimSpace(string(it.Value)), 10, 64)
						seen[op.Key] = it
					}
				case 2:
					op.Kind = lincheck.Write
					_, err = cl.Put(cx, op.Key, val)
				case 3:
					op.Kind = lincheck.CAS
					it := seen[op.Key]
					op.Expect, _ = strconv.ParseInt(strings.TrimSpace(string(it.Value)), 10, 64)
					_, err = cl.PutIf(cx, op.Key, val, it.Version)
					var ve *client.VersionError
					if errors.As(err, &ve) {
						op.OK, err = false, nil
						delete(seen, op.Key)
					}
				case 4:
					op.Kind = lincheck.Delete
					err = cl.Delete(cx, op.Key)
				}
				cancel()
				op.Return = int64(time.Since(start))
				if err != nil {
					op.Return = lincheck.Pending
				}
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
				time.Sleep(rand.N(8 * time.Millisecond))
			}
		}()
	}
	faults := 0
	for time.Since(start) < run-3*time.Second {
		id := c.leader()
		if faults%2 == 0 {
			c.kill(id)
			time.Sleep(900 * time.Millisecond)
			c.start(id)
		} else {
			c.isolate(id, true)
			time.Sleep(900 * time.Millisecond)
			c.isolate(id, false)
		}
		faults++
		time.Sleep(300 * time.Millisecond)
	}
	wg.Wait()
	unknown := 0
	for _, o := range history {
		if o.Return == lincheck.Pending {
			unknown++
		}
	}
	t.Logf("%d operations, %d with unknown outcome, %d leader faults", len(history), unknown, faults)
	if len(history) < 500 {
		t.Errorf("only %d operations completed", len(history))
	}
	switch res, detail := lincheck.Check(history, 50_000_000); res {
	case lincheck.Violation:
		t.Fatalf("not linearizable:\n%s", detail)
	case lincheck.Exhausted:
		t.Fatal("checker ran out of budget")
	}
}

// An isolated leader must neither acknowledge writes nor serve reads, both of
// which the original implementation did.
func TestIsolatedLeaderServesNothing(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, nil)
	old := c.leader()
	if _, err := c.client().Put(ctx(t, 10*time.Second), "k", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	c.isolate(old, true)
	do := func(method, body string) int {
		req, _ := http.NewRequest(method, "http://"+c.http[old]+"/v1/kv/k", strings.NewReader(body))
		cl := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := cl.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := do("PUT", "lost"); code < 500 {
		t.Fatalf("isolated leader answered a write with %d", code)
	}
	if code := do("GET", ""); code < 500 {
		t.Fatalf("isolated leader answered a read with %d", code)
	}
}

// A node that was down while the log was compacted catches up by snapshot.
func TestSnapshotCatchUp(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, func(cfg *replica.Config) {
		cfg.Store = lsm.Options{MemtableSize: 64 << 10}
		cfg.RetainEntries, cfg.FlushEntries, cfg.SegmentSize = 50, 200, 64<<10
	})
	down := c.leader()%3 + 1
	c.kill(down)
	cl := c.client()
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				if _, err := cl.Put(ctx(t, 20*time.Second), fmt.Sprintf("k%d-%d", w, i), make([]byte, 500)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	c.start(down)
	want := c.nodes[c.leader()].node.Status().Commit
	for deadline := time.Now().Add(20 * time.Second); c.nodes[down].node.Status().Applied < want; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("stuck at %d of %d", c.nodes[down].node.Status().Applied, want)
		}
	}
	if first := c.nodes[down].node.Status().FirstLog; first == 1 {
		t.Fatal("caught up from the log; the test did not exercise snapshots")
	}
	s := c.nodes[down].node.LocalSnapshot()
	defer s.Close()
	n := 0
	for it := s.Iter([]byte("d"), []byte("e")); it.Valid(); it.Next() {
		n++
	}
	if n != 1600 {
		t.Fatalf("replica holds %d keys, want 1600", n)
	}
}

// Replace every original node, one after another, while clients write. At the
// end only new nodes hold the data, and all of it must be there.
func TestReplaceEveryNode(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, func(cfg *replica.Config) {
		cfg.Store = lsm.Options{MemtableSize: 32 << 10}
		cfg.RetainEntries, cfg.FlushEntries, cfg.SegmentSize = 50, 200, 32<<10
	})
	for id := uint64(4); id <= 6; id++ {
		c.raft[id], c.http[id], c.dirs[id], c.joins[id] = freeAddr(t), freeAddr(t), t.TempDir(), true
	}
	admin := c.client()
	var stop atomic.Bool
	var wg sync.WaitGroup
	counts := make([]int, 32)
	for w := range counts {
		wg.Add(1)
		cl := c.client()
		go func() {
			defer wg.Done()
			for ; !stop.Load(); counts[w]++ {
				if _, err := cl.Put(ctx(t, 20*time.Second), fmt.Sprintf("w%d-%d", w, counts[w]), []byte("x")); err != nil {
					t.Errorf("write during replacement: %v", err)
					return
				}
			}
		}()
	}
	// Enough history that a new node needs a snapshot, not just the log.
	waitFor(t, "the log to be compacted", func() bool {
		return c.nodes[1].node.Status().FirstLog > 1 && c.nodes[2].node.Status().FirstLog > 1 && c.nodes[3].node.Status().FirstLog > 1
	})
	for id := uint64(4); id <= 6; id++ {
		old := id - 3
		c.start(id)
		if _, err := admin.AddMember(ctx(t, 20*time.Second), client.Member{ID: id, Raft: c.raft[id], HTTP: c.http[id]}); err != nil {
			t.Fatalf("add %d: %v", id, err)
		}
		waitFor(t, fmt.Sprintf("node %d to become a voter", id), func() bool {
			ms, err := admin.Members(ctx(t, 5*time.Second))
			for _, m := range ms {
				if err == nil && m.ID == id {
					return !m.Learner
				}
			}
			return false
		})
		if c.nodes[id].node.Status().FirstLog == 1 {
			t.Errorf("node %d did not start from a snapshot", id)
		}
		// The promotion may still be committing, which refuses other changes.
		waitFor(t, fmt.Sprintf("node %d to be removed", old), func() bool {
			ms, err := admin.RemoveMember(ctx(t, 20*time.Second), old)
			return err == nil && len(ms) == 3
		})
		c.kill(old)
	}
	stop.Store(true)
	wg.Wait()
	total := 0
	for w, n := range counts {
		total += n
		for i := range n {
			if _, err := admin.Get(ctx(t, 10*time.Second), fmt.Sprintf("w%d-%d", w, i)); err != nil {
				t.Fatalf("w%d-%d: %v", w, i, err)
			}
		}
	}
	t.Logf("%d writes during three replacements, all present", total)
	if total < 100 {
		t.Errorf("only %d writes", total)
	}
	if _, err := admin.AddMember(ctx(t, 10*time.Second), client.Member{ID: 1, Raft: c.raft[1], HTTP: c.http[1]}); err == nil {
		t.Error("the ID of a removed node was accepted again")
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}
