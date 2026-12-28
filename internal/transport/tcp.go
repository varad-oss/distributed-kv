// Package transport carries Raft messages between nodes over TCP.
//
// Each node dials every peer and uses that connection only for sending, so a
// pair of nodes shares two one-way streams. Messages are length-prefixed
// frames. Delivery is best effort: when a queue is full or a peer unreachable,
// messages are dropped, which Raft is designed to tolerate. Snapshots travel on
// their own connections so that they never delay heartbeats.
package transport

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
)

const (
	magic        = "DKV1"
	kindMessages = 'm'
	kindSnapshot = 's'

	maxFrame     = 64 << 20
	queueLen     = 4096
	dialTimeout  = time.Second
	writeTimeout = 5 * time.Second
	idleTimeout  = 30 * time.Second // for a snapshot transfer to make progress
)

// Handler receives messages.
type Handler interface {
	Step(m raft.Message)
	StepSnapshot(m raft.Message, r io.Reader) error
}

// Stats counts traffic.
type Stats struct{ Sent, Dropped, BytesSent, Snapshots atomic.Uint64 }

// TCP is a transport. Create it with Listen, then call Serve once the handler
// exists.
type TCP struct {
	Stats   Stats
	cluster string
	id      uint64
	ln      net.Listener
	log     *slog.Logger
	peers   map[uint64]*peer
	handler Handler
	blocked sync.Map // peer ID -> true; see Block

	mu     sync.Mutex
	conns  map[net.Conn]bool
	closed bool
	stop   chan struct{}
	wg     sync.WaitGroup
}

type peer struct {
	id      uint64
	addr    string
	queue   chan raft.Message
	snapped atomic.Bool // a snapshot is being sent
}

// Listen binds addr. peers maps every other node's ID to its address. Nodes
// only talk to nodes with the same cluster name.
func Listen(cluster string, id uint64, addr string, peers map[uint64]string, log *slog.Logger) (*TCP, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	t := &TCP{cluster: cluster, id: id, ln: ln, log: log, peers: map[uint64]*peer{}, conns: map[net.Conn]bool{}, stop: make(chan struct{})}
	for pid, a := range peers {
		t.peers[pid] = &peer{id: pid, addr: a, queue: make(chan raft.Message, queueLen)}
	}
	return t, nil
}

// Addr is the bound address.
func (t *TCP) Addr() net.Addr { return t.ln.Addr() }

// SetPeer changes a peer's address. It must be called before Serve.
func (t *TCP) SetPeer(id uint64, addr string) { t.peers[id].addr = addr }

// Serve starts sending and receiving.
func (t *TCP) Serve(h Handler) {
	t.handler = h
	for _, p := range t.peers {
		t.wg.Add(1)
		go t.sendLoop(p)
	}
	t.wg.Add(1)
	go t.acceptLoop()
}

// Block drops all traffic to and from a peer, for partition tests.
func (t *TCP) Block(id uint64, blocked bool) {
	if blocked {
		t.blocked.Store(id, true)
	} else {
		t.blocked.Delete(id)
	}
}

func (t *TCP) isBlocked(id uint64) bool { _, b := t.blocked.Load(id); return b }

// track registers a connection to be closed on shutdown.
func (t *TCP) track(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		c.Close()
		return false
	}
	t.conns[c] = true
	return true
}

func (t *TCP) untrack(c net.Conn) {
	c.Close()
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
}

// Close stops all goroutines and waits for them.
func (t *TCP) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	close(t.stop)
	t.ln.Close()
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
}

func (t *TCP) dial(p *peer, kind byte) (net.Conn, error) {
	c, err := net.DialTimeout("tcp", p.addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	if !t.track(c) {
		return nil, net.ErrClosed
	}
	hello := append([]byte(magic), kind)
	hello = binary.AppendUvarint(hello, t.id)
	hello = binary.AppendUvarint(hello, uint64(len(t.cluster)))
	hello = append(hello, t.cluster...)
	c.SetWriteDeadline(time.Now().Add(writeTimeout))
	if _, err := c.Write(hello); err != nil {
		t.untrack(c)
		return nil, err
	}
	return c, nil
}

// Send queues a message without blocking.
func (t *TCP) Send(m raft.Message) {
	p := t.peers[m.To]
	if p == nil || t.isBlocked(m.To) {
		t.Stats.Dropped.Add(1)
		return
	}
	select {
	case p.queue <- m:
	default:
		t.Stats.Dropped.Add(1)
	}
}

func (t *TCP) sendLoop(p *peer) {
	defer t.wg.Done()
	var conn net.Conn
	var w *bufio.Writer
	var buf []byte
	var retryAt time.Time
	var dead *atomic.Bool
	down := false
	defer func() {
		if conn != nil {
			t.untrack(conn)
		}
	}()
	fail := func(err error) {
		if conn != nil {
			t.untrack(conn)
			conn = nil
		}
		retryAt = time.Now().Add(100 * time.Millisecond)
		if !down {
			t.log.Warn("peer unreachable", "peer", p.id, "addr", p.addr, "err", err)
			down = true
		}
	}
	for {
		var m raft.Message
		select {
		case m = <-p.queue:
		case <-t.stop:
			return
		}
		if conn != nil && dead.Load() {
			t.untrack(conn) // the peer restarted: redial now, not one message late
			conn = nil
		}
		if conn == nil {
			if time.Now().Before(retryAt) {
				t.Stats.Dropped.Add(1)
				continue
			}
			c, err := t.dial(p, kindMessages)
			if err != nil {
				fail(err)
				t.Stats.Dropped.Add(1)
				continue
			}
			if down {
				t.log.Info("peer reachable", "peer", p.id)
				down = false
			}
			conn, w, dead = c, bufio.NewWriterSize(c, 256<<10), new(atomic.Bool)
			t.wg.Add(1)
			go func(dead *atomic.Bool) {
				// The peer never writes on this connection, so a read only
				// returns when it is closed.
				defer t.wg.Done()
				io.Copy(io.Discard, c)
				dead.Store(true)
			}(dead)
		}
		conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		// Write everything already queued before flushing.
		var err error
		for more := true; more && err == nil; {
			buf = raft.AppendMessage(append(buf[:0], 0, 0, 0, 0), &m)
			binary.LittleEndian.PutUint32(buf, uint32(len(buf)-4))
			_, err = w.Write(buf)
			t.Stats.Sent.Add(1)
			t.Stats.BytesSent.Add(uint64(len(buf)))
			select {
			case m = <-p.queue:
			default:
				more = false
			}
		}
		if err == nil {
			err = w.Flush()
		}
		if err != nil {
			fail(err)
		}
		if cap(buf) > 4<<20 {
			buf = nil
		}
	}
}

// SendSnapshot streams a snapshot in the background.
func (t *TCP) SendSnapshot(m raft.Message, s *lsm.Snapshot, done func(bool)) {
	p := t.peers[m.To]
	t.mu.Lock()
	ok := !t.closed && p != nil && !t.isBlocked(m.To) && p.snapped.CompareAndSwap(false, true)
	if ok {
		t.wg.Add(1)
	}
	t.mu.Unlock()
	if !ok {
		s.Close()
		go done(false) // the caller is on the node's goroutine
		return
	}
	go func() {
		defer t.wg.Done()
		start := time.Now()
		n, err := t.sendSnapshot(p, m, s)
		s.Close()
		p.snapped.Store(false)
		if err != nil {
			t.log.Warn("sending snapshot failed", "peer", p.id, "err", err)
		} else {
			t.Stats.Snapshots.Add(1)
			t.log.Info("sent snapshot", "peer", p.id, "index", m.LogIndex, "bytes", n, "took", time.Since(start))
		}
		go done(err == nil)
	}()
}

func (t *TCP) sendSnapshot(p *peer, m raft.Message, s *lsm.Snapshot) (int64, error) {
	c, err := t.dial(p, kindSnapshot)
	if err != nil {
		return 0, err
	}
	defer t.untrack(c)
	b := raft.AppendMessage(make([]byte, 4), &m)
	binary.LittleEndian.PutUint32(b, uint32(len(b)-4))
	if _, err := c.Write(b); err != nil {
		return 0, err
	}
	n, err := s.WriteTo(deadlineWriter{c})
	if err != nil {
		return n, err
	}
	// Wait for the receiver to confirm it has installed or refused it.
	c.SetReadDeadline(time.Now().Add(2 * time.Minute))
	var ack [1]byte
	if _, err := io.ReadFull(c, ack[:]); err != nil {
		return n, err
	}
	if ack[0] != 1 {
		return n, errors.New("peer rejected the snapshot")
	}
	return n, nil
}

// deadlineWriter fails only if no progress is made for writeTimeout.
type deadlineWriter struct{ c net.Conn }

func (d deadlineWriter) Write(b []byte) (int, error) {
	d.c.SetWriteDeadline(time.Now().Add(writeTimeout))
	return d.c.Write(b)
}

func (t *TCP) acceptLoop() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.stop:
				return
			case <-time.After(50 * time.Millisecond): // e.g. out of descriptors
				t.log.Error("accept failed", "err", err)
				continue
			}
		}
		if !t.track(c) {
			return
		}
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			defer t.untrack(c)
			if err := t.receive(c); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				t.log.Warn("peer connection closed", "remote", c.RemoteAddr(), "err", err)
			}
		}()
	}
}

func readFrame(r *bufio.Reader) (raft.Message, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return raft.Message{}, err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	if n > maxFrame {
		return raft.Message{}, fmt.Errorf("frame of %d bytes", n)
	}
	b := make([]byte, n) // not reused: log entries keep pointing into it
	if _, err := io.ReadFull(r, b); err != nil {
		return raft.Message{}, err
	}
	return raft.DecodeMessage(b)
}

func (t *TCP) receive(c net.Conn) error {
	c.SetReadDeadline(time.Now().Add(writeTimeout))
	r := bufio.NewReaderSize(c, 256<<10)
	var hello [5]byte
	if _, err := io.ReadFull(r, hello[:]); err != nil {
		return err
	}
	if string(hello[:4]) != magic {
		return errors.New("not a dkv peer")
	}
	from, err := binary.ReadUvarint(r)
	if err != nil {
		return err
	}
	n, err := binary.ReadUvarint(r)
	if err != nil || n > 256 {
		return fmt.Errorf("bad handshake: %v", err)
	}
	name := make([]byte, n)
	if _, err := io.ReadFull(r, name); err != nil {
		return err
	}
	if t.peers[from] == nil || string(name) != t.cluster {
		return fmt.Errorf("refusing node %d of cluster %q", from, name)
	}
	if hello[4] == kindSnapshot {
		m, err := readFrame(r)
		if err != nil {
			return err
		}
		if m.From != from || t.isBlocked(from) {
			return nil
		}
		err = t.handler.StepSnapshot(m, deadlineReader{c, r})
		ack := []byte{1}
		if err != nil {
			ack[0] = 0
		}
		c.SetWriteDeadline(time.Now().Add(writeTimeout))
		c.Write(ack)
		return err
	}
	// Followers rarely write to each other, so silence is normal here. TCP
	// keep-alive, which Go enables by default, detects dead hosts.
	c.SetReadDeadline(time.Time{})
	for {
		m, err := readFrame(r)
		if err != nil {
			return err
		}
		if m.From != from {
			return fmt.Errorf("node %d sent a message as %d", from, m.From)
		}
		if !t.isBlocked(from) {
			t.handler.Step(m)
		}
	}
}

type deadlineReader struct {
	c net.Conn
	r io.Reader
}

func (d deadlineReader) Read(b []byte) (int, error) {
	d.c.SetReadDeadline(time.Now().Add(idleTimeout))
	return d.r.Read(b)
}
