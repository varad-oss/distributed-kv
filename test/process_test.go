package test

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/varad-oss/distributed-kv/client"
)

// procs runs the real binary, one process per node.
type procs struct {
	t     *testing.T
	bin   string
	peers string
	http  []string
	dirs  []string
	cmds  []*exec.Cmd
	logs  []*bytes.Buffer
}

func startProcs(t *testing.T, n int) *procs {
	p := &procs{t: t, bin: filepath.Join(t.TempDir(), "dkv"), cmds: make([]*exec.Cmd, n), logs: make([]*bytes.Buffer, n)}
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
	cmd := exec.Command(p.bin, "-id", fmt.Sprint(i+1), "-peers", p.peers, "-data", p.dirs[i], "-tick", "20ms")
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
