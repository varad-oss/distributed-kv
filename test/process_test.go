package test

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/varad-oss/distributed-kv/client"
	"github.com/varad-oss/distributed-kv/internal/certs"
)

// procs runs the real binary, one process per node.
type procs struct {
	t     *testing.T
	bin   string
	args  []string // extra flags for every node
	peers string
	http  []string
	dirs  []string
	cmds  []*exec.Cmd
	logs  []*bytes.Buffer
}

func startProcs(t *testing.T, n int, args ...string) *procs {
	p := &procs{t: t, args: args, bin: filepath.Join(t.TempDir(), "dkv"), cmds: make([]*exec.Cmd, n), logs: make([]*bytes.Buffer, n)}
	if out, err := exec.Command("go", "build", "-o", p.bin, "../cmd/dkv").CombinedOutput(); err != nil {
		t.Fatalf("build: %s", out)
	}
	var peers []string
	for i := range n {
		h := freeAddr(t)
		p.http, p.dirs = append(p.http, h), append(p.dirs, t.TempDir())
		peers = append(peers, fmt.Sprintf("%d=%s/%s", i+1, freeAddr(t), h))
	}
	p.peers = strings.Join(peers, ",")
	for i := range n {
		p.start(i)
	}
	t.Cleanup(func() {
		for i := range p.cmds {
			p.signal(i, syscall.SIGKILL)
			if t.Failed() {
				t.Logf("node %d:\n%s", i+1, p.logs[i])
			}
		}
	})
	return p
}

func (p *procs) start(i int) {
	cmd := exec.Command(p.bin, append([]string{"-id", fmt.Sprint(i + 1), "-peers", p.peers, "-data", p.dirs[i], "-tick", "20ms"}, p.args...)...)
	if p.logs[i] == nil {
		p.logs[i] = &bytes.Buffer{}
	}
	cmd.Stderr = p.logs[i]
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	p.cmds[i] = cmd
}

// signal sends sig and waits for the process to exit.
func (p *procs) signal(i int, sig syscall.Signal) {
	if p.cmds[i] != nil {
		p.cmds[i].Process.Signal(sig)
		p.cmds[i].Wait()
		p.cmds[i] = nil
	}
}

func (p *procs) leader() int {
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for i, a := range p.http {
			out, err := exec.Command("curl", "-s", "-m1", "http://"+a+"/v1/status").Output()
			if err == nil && bytes.Contains(out, []byte(`"role":"leader"`)) {
				return i
			}
		}
	}
	p.t.Fatal("no leader")
	return 0
}

// Every acknowledged write must survive kill -9 of the leader, and then of the
// whole cluster at once, under load.
func TestAcknowledgedWritesSurviveKill9(t *testing.T) {
	t.Parallel()
	p := startProcs(t, 3)
	p.leader()
	cl := client.New(p.http...)
	var stop atomic.Bool
	var mu sync.Mutex
	acked := map[string]string{}
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				k, v := fmt.Sprintf("w%d-%d", w, i), fmt.Sprintf("%d", i*w)
				cx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, err := cl.Put(cx, k, []byte(v))
				cancel()
				if err == nil {
					mu.Lock()
					acked[k] = v
					mu.Unlock()
				}
			}
		}()
	}
	for range 3 {
		time.Sleep(700 * time.Millisecond)
		l := p.leader()
		p.signal(l, syscall.SIGKILL)
		time.Sleep(700 * time.Millisecond)
		p.start(l)
	}
	p.leader()
	time.Sleep(300 * time.Millisecond)
	for i := range p.cmds {
		p.cmds[i].Process.Kill()
	}
	for i := range p.cmds {
		p.signal(i, syscall.SIGKILL)
	}
	stop.Store(true)
	for i := range p.cmds {
		p.start(i)
	}
	wg.Wait()
	p.leader()
	got := map[string]string{}
	for after, more := "", true; more; {
		items, m, err := cl.Scan(ctx(t, 20*time.Second), "w", after, 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range items {
			got[it.Key], after = string(it.Value), it.Key
		}
		more = m
	}
	lost := 0
	for k, v := range acked {
		if got[k] != v {
			lost++
		}
	}
	t.Logf("%d writes acknowledged, %d lost", len(acked), lost)
	if lost > 0 || len(acked) < 100 {
		t.Fatalf("%d of %d acknowledged writes lost", lost, len(acked))
	}
}

// SIGTERM hands leadership over, so clients see a blip rather than an
// election timeout; and a data directory cannot be shared or swapped.
func TestOperations(t *testing.T) {
	t.Parallel()
	p := startProcs(t, 3)
	l := p.leader()
	out, err := exec.Command(p.bin, "-id", fmt.Sprint(l+1), "-peers", p.peers, "-data", p.dirs[l]).CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("in use")) {
		t.Fatalf("second process on one directory: %v %s", err, out)
	}
	p.signal(l, syscall.SIGTERM)
	if !bytes.Contains(p.logs[l].Bytes(), []byte("shutting down")) {
		t.Fatal("no graceful shutdown")
	}
	if n := p.leader(); n == l {
		t.Fatal("stopped node still leads")
	}
	other := (l + 1) % 3
	out, err = exec.Command(p.bin, "-id", fmt.Sprint(other+1), "-peers", p.peers, "-data", p.dirs[l]).CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("belongs to")) {
		t.Fatalf("started with another node's data: %v %s", err, out)
	}
}

func TestTLSAndTokens(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := certs.Generate(dir, []string{"127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	f := func(n string) string { return filepath.Join(dir, n) }
	const reader, writer, admin = "reader-0123456789", "writer-0123456789", "admin-0123456789"
	if err := os.WriteFile(f("tokens"), []byte("# test\nread "+reader+"\nwrite "+writer+"\nadmin "+admin+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := startProcs(t, 3, "-tls-cert", f("node.pem"), "-tls-key", f("node-key.pem"), "-tls-ca", f("ca.pem"), "-tokens", f("tokens"))
	pool, err := certs.Pool(f("ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	as := func(token string) *client.Client {
		return client.NewWithConfig(client.Config{Endpoints: p.http, TLS: &tls.Config{RootCAs: pool}, Token: token})
	}
	// This also proves that the nodes accept each other's certificates.
	if _, err := as(writer).Put(ctx(t, 20*time.Second), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if it, err := as(reader).Get(ctx(t, 10*time.Second), "k"); err != nil || string(it.Value) != "v" {
		t.Fatalf("read: %q %v", it.Value, err)
	}
	denied := func(what string, err error, code string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), code) {
			t.Errorf("%s: got %v, want HTTP %s", what, err, code)
		}
	}
	_, err = as("").Get(ctx(t, 10*time.Second), "k")
	denied("read without a token", err, "401")
	_, err = as("wrong-0123456789").Get(ctx(t, 10*time.Second), "k")
	denied("read with an unknown token", err, "401")
	_, err = as(reader).Put(ctx(t, 10*time.Second), "k", nil)
	denied("write with a read token", err, "403")
	_, err = as(writer).RemoveMember(ctx(t, 10*time.Second), 3)
	denied("removing a node with a write token", err, "403")
	if ms, err := as(admin).Members(ctx(t, 10*time.Second)); err != nil || len(ms) != 3 {
		t.Errorf("members: %v %v", ms, err)
	}

	// A peer without a certificate from the CA is turned away.
	raftAddr, _, _ := strings.Cut(strings.SplitN(p.peers, "=", 2)[1], "/")
	other := t.TempDir()
	if err := certs.Generate(other, []string{"127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	stranger, err := tls.LoadX509KeyPair(filepath.Join(other, "node.pem"), filepath.Join(other, "node-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	for what, certs := range map[string][]tls.Certificate{"no": nil, "a foreign": {stranger}} {
		c, err := tls.Dial("tcp", raftAddr, &tls.Config{RootCAs: pool, Certificates: certs})
		if err == nil { // TLS 1.3 reports the refusal on the first read
			c.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, err = c.Read(make([]byte, 1))
			c.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "certificate") {
			t.Errorf("peer with %s certificate: %v", what, err)
		}
	}
}
