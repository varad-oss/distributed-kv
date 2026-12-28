// Command dkv runs one node of the store.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/varad-oss/distributed-kv/internal/certs"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/metrics"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/replica"
	"github.com/varad-oss/distributed-kv/internal/server"
	"github.com/varad-oss/distributed-kv/internal/transport"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

type config struct {
	id         uint64
	cluster    string
	peers      string
	dir        string
	raftListen string
	httpListen string
	debug      string
	logFormat  string
	tick       time.Duration
	election   int
	timeout    time.Duration
	memtable   int
	cache      int
	logMB      int
	join       bool
	cert       string
	key        string
	ca         string
	tokens     string
}

type member struct{ raft, http string }

// parsePeers reads "1=raftAddr/httpAddr,2=...". Every node is given the same
// value, including its own entry.
func parsePeers(s string) (map[uint64]member, error) {
	out := map[uint64]member{}
	for _, p := range strings.Split(s, ",") {
		id, addrs, ok := strings.Cut(strings.TrimSpace(p), "=")
		r, h, ok2 := strings.Cut(addrs, "/")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok || !ok2 || err != nil || n == 0 {
			return nil, fmt.Errorf("invalid peer %q: want ID=raftHost:port/httpHost:port with ID > 0", p)
		}
		for _, a := range []string{r, h} {
			if host, port, err := net.SplitHostPort(a); err != nil || host == "" || port == "" {
				return nil, fmt.Errorf("invalid address %q in peer %q", a, p)
			}
		}
		if _, dup := out[n]; dup {
			return nil, fmt.Errorf("node %d is listed twice", n)
		}
		out[n] = member{r, h}
	}
	return out, nil
}

func portOf(addr string) string { _, p, _ := net.SplitHostPort(addr); return ":" + p }

func main() {
	var c config
	flag.Uint64Var(&c.id, "id", 0, "this node's ID (required)")
	flag.StringVar(&c.cluster, "cluster", "dkv", "cluster name; nodes refuse peers of other clusters")
	flag.StringVar(&c.peers, "peers", "", "initial members as ID=raftHost:port/httpHost:port, comma separated (required). Ignored once the membership has been changed")
	flag.StringVar(&c.dir, "data", "", "data directory (required)")
	flag.StringVar(&c.raftListen, "raft-listen", "", "peer listen address (default: port of this node's entry, all interfaces)")
	flag.StringVar(&c.httpListen, "http-listen", "", "client listen address (default: port of this node's entry, all interfaces)")
	flag.StringVar(&c.debug, "debug-listen", "", "serve pprof here, e.g. localhost:6060 (default: off)")
	flag.StringVar(&c.logFormat, "log", "text", "log format: text or json")
	flag.DurationVar(&c.tick, "tick", 50*time.Millisecond, "heartbeat interval")
	flag.IntVar(&c.election, "election-ticks", 10, "minimum election timeout in ticks")
	flag.DurationVar(&c.timeout, "timeout", 5*time.Second, "client request timeout")
	flag.IntVar(&c.memtable, "memtable-mb", 16, "memtable size in MiB")
	flag.IntVar(&c.cache, "cache-mb", 64, "block cache size in MiB")
	flag.IntVar(&c.logMB, "log-mb", 32, "memory for recent log entries, in MiB")
	flag.BoolVar(&c.join, "join", false, "start empty and wait to be added to a running cluster; -peers then needs only this node's entry")
	flag.StringVar(&c.cert, "tls-cert", "", "certificate for peers and clients; needs -tls-key and -tls-ca")
	flag.StringVar(&c.key, "tls-key", "", "private key of -tls-cert")
	flag.StringVar(&c.ca, "tls-ca", "", "CA that signs every node's certificate; use it for nothing else")
	flag.StringVar(&c.tokens, "tokens", "", "file of \"read|write|admin TOKEN\" lines; clients then need one of them")
	flag.Parse()

	h := slog.Handler(slog.NewTextHandler(os.Stderr, nil))
	if c.logFormat == "json" {
		h = slog.NewJSONHandler(os.Stderr, nil)
	}
	log := slog.New(h).With("node", c.id)
	if err := run(c, log); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(c config, log *slog.Logger) error {
	members, err := parsePeers(c.peers)
	if err != nil {
		return err
	}
	self, ok := members[c.id]
	if !ok {
		return fmt.Errorf("-id %d is not in -peers", c.id)
	}
	if c.dir == "" {
		return errors.New("-data is required")
	}
	if c.memtable <= 0 || c.cache <= 0 || c.logMB <= 0 || c.tick <= 0 || c.timeout <= 0 {
		return errors.New("sizes and durations must be positive")
	}
	if c.raftListen == "" {
		c.raftListen = portOf(self.raft)
	}
	if c.httpListen == "" {
		c.httpListen = portOf(self.http)
	}
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return err
	}
	unlock, err := vfs.LockDir(c.dir)
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkIdentity(c); err != nil {
		return err
	}

	var peerTLS, clientTLS *tls.Config
	if c.cert != "" || c.key != "" || c.ca != "" {
		if peerTLS, clientTLS, err = certs.Load(c.cert, c.key, c.ca); err != nil {
			return fmt.Errorf("TLS: %w", err)
		}
	}
	var tokens *server.Tokens
	if c.tokens != "" {
		f, err := os.Open(c.tokens)
		if err != nil {
			return err
		}
		tokens, err = server.ParseTokens(f)
		f.Close()
		if err != nil {
			return err
		}
		if clientTLS == nil {
			log.Warn("tokens are sent in the clear without TLS")
		}
	}
	var initial []raft.Member
	if !c.join {
		for id, m := range members {
			initial = append(initial, raft.Member{ID: id, Addr: server.JoinAddr(m.raft, m.http)})
		}
	}
	net_, err := transport.Listen(transport.Config{Cluster: c.cluster, ID: c.id, Listen: c.raftListen, Advertise: self.raft, TLS: peerTLS, Log: log})
	if err != nil {
		return err
	}
	defer net_.Close()

	reg := &metrics.Registry{}
	fsync := reg.Histogram("dkv_log_save_seconds", "Time to write and fsync one log record.", "", 50e-6, 16)
	batch := reg.Histogram("dkv_log_batch_entries", "Entries sharing one fsync.", "", 1, 13)
	start := time.Now()
	node, err := replica.Start(replica.Config{
		ID: c.id, Members: initial, FS: vfs.OS{}, Dir: c.dir,
		Store:         lsm.Options{MemtableSize: c.memtable << 20, BlockCacheSize: c.cache << 20},
		ElectionTicks: c.election, RetainBytes: c.logMB << 20, Seed: uint64(time.Now().UnixNano()),
		OnSave: func(n int, d time.Duration) {
			fsync.Observe(d.Seconds())
			if n > 0 {
				batch.Observe(float64(n))
			}
		},
	}, c.tick, net_)
	if err != nil {
		return err
	}
	defer node.Stop()
	st := node.Status()
	log.Info("recovered", "took", time.Since(start), "term", st.Term, "applied", st.Applied, "last_index", st.LastIndex)
	registerGauges(reg, node, net_)
	net_.Serve(node)

	srv := &http.Server{Addr: c.httpListen, Handler: server.New(node, server.Options{Timeout: c.timeout, Registry: reg, Log: log, TLS: clientTLS != nil, Tokens: tokens}),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute}
	ln, err := net.Listen("tcp", c.httpListen)
	if err != nil {
		return err
	}
	if clientTLS != nil {
		ln = tls.NewListener(ln, clientTLS)
	}
	failed := make(chan error, 2)
	go func() { failed <- srv.Serve(ln) }()
	if c.debug != "" {
		go func() { failed <- http.ListenAndServe(c.debug, nil) }()
	}
	log.Info("serving", "http", ln.Addr().String(), "raft", net_.Addr().String())
	go logRoleChanges(node, log)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	select {
	case <-ctx.Done():
	case err := <-failed:
		return err
	case <-node.Done():
		// Storage failed. Continuing could acknowledge writes that are not
		// durable, so stop and let the rest of the cluster carry on.
		return fmt.Errorf("replica stopped: %w", node.Err())
	}
	log.Info("shutting down")
	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	node.TransferLeadership(sctx) // hand over first, so clients barely notice
	if err := srv.Shutdown(sctx); err != nil {
		log.Warn("some requests were cut off", "err", err)
	}
	return nil // deferred: transport closes after node stops accepting from it
}

// checkIdentity refuses to run node A on node B's data, which would let one
// voter vote twice.
func checkIdentity(c config) error {
	name, want := filepath.Join(c.dir, "IDENTITY"), fmt.Sprintf("%s/%d\n", c.cluster, c.id)
	got, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return vfs.WriteFileAtomic(vfs.OS{}, name, []byte(want))
	}
	if err == nil && string(got) != want {
		return fmt.Errorf("data directory belongs to node %q, not %q", strings.TrimSpace(string(got)), strings.TrimSpace(want))
	}
	return err
}

func logRoleChanges(n *replica.Node, log *slog.Logger) {
	var last raft.Status
	for {
		select {
		case <-n.Done():
			return
		case <-time.After(20 * time.Millisecond):
		}
		if st := n.Status(); st.Role != last.Role || st.Term != last.Term || st.Leader != last.Leader {
			log.Info("raft state", "role", st.Role.String(), "term", st.Term, "leader", st.Leader)
			last = st
		}
	}
}

func registerGauges(reg *metrics.Registry, n *replica.Node, t *transport.TCP) {
	g := func(name, help string, f func() float64) { reg.Func(name, help, "gauge", f) }
	ct := func(name, help string, f func() float64) { reg.Func(name, help, "counter", f) }
	g("dkv_raft_term", "Current term.", func() float64 { return float64(n.Status().Term) })
	g("dkv_raft_is_leader", "1 if this node is leader.", func() float64 {
		if n.Status().Role == raft.Leader {
			return 1
		}
		return 0
	})
	g("dkv_raft_commit_index", "Highest committed log index known.", func() float64 { return float64(n.Status().Commit) })
	g("dkv_raft_applied_index", "Highest applied log index.", func() float64 { return float64(n.Status().Applied) })
	g("dkv_raft_max_follower_lag", "Entries the slowest follower is behind (leader only).", func() float64 {
		st := n.Status()
		lag := uint64(0)
		for _, m := range st.Match {
			if m < st.LastIndex {
				lag = max(lag, st.LastIndex-m)
			}
		}
		return float64(lag)
	})
	g("dkv_store_durable_index", "Log index covered by flushed tables.", func() float64 { return float64(n.StoreStats().DurableIndex) })
	g("dkv_store_l0_tables", "Tables in level 0.", func() float64 { return float64(n.StoreStats().LevelFiles[0]) })
	g("dkv_store_bytes", "Bytes in tables.", func() float64 {
		var b uint64
		for _, l := range n.StoreStats().LevelBytes {
			b += l
		}
		return float64(b)
	})
	ct("dkv_store_flushed_bytes_total", "Bytes written by memtable flushes.", func() float64 { return float64(n.StoreStats().FlushBytes) })
	ct("dkv_store_compacted_bytes_total", "Bytes written by compactions.", func() float64 { return float64(n.StoreStats().CompactBytes) })
	ct("dkv_store_stall_seconds_total", "Time writes were blocked by background work.", func() float64 { return float64(n.StoreStats().StallNanos) / 1e9 })
	ct("dkv_store_cache_hits_total", "Block cache hits.", func() float64 { return float64(n.StoreStats().CacheHits) })
	ct("dkv_store_cache_misses_total", "Block cache misses.", func() float64 { return float64(n.StoreStats().CacheMisses) })
	ct("dkv_transport_sent_total", "Messages sent to peers.", func() float64 { return float64(t.Stats.Sent.Load()) })
	ct("dkv_transport_dropped_total", "Messages dropped before sending.", func() float64 { return float64(t.Stats.Dropped.Load()) })
	ct("dkv_transport_snapshots_total", "Snapshots sent.", func() float64 { return float64(t.Stats.Snapshots.Load()) })
}
