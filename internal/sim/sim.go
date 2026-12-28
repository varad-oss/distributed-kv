// Package sim runs a whole cluster inside one goroutine with simulated time,
// network and disks, injects faults, and checks what clients observed.
//
// Everything above the operating system is the production code: Raft, the log,
// the LSM tree, the state machine and the replica logic. Every source of
// nondeterminism is drawn from one seeded generator, so a failing seed replays
// exactly.
package sim

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"

	"github.com/varad-oss/distributed-kv/internal/kv"
	"github.com/varad-oss/distributed-kv/internal/lincheck"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/replica"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// Options selects a scenario. The zero value of each field disables it.
type Options struct {
	Seed     uint64
	Nodes    int
	Clients  int
	Keys     int
	Duration int64 // milliseconds of faults and load
	LossPct  int   // chance that a message is dropped
	DupPct   int   // chance that it is delivered twice
	FaultMs  int64 // mean time between injected faults
	ChurnMs  int64 // mean time between membership changes
	LyingFS  bool  // disks acknowledge fsync without doing it
	Trace    func(format string, args ...any)
}

// Report summarises a run.
type Report struct {
	Ops, Unknown, Retries                   int
	Crashes, Partitions, Pauses, DiskFaults int
	Snapshots, Elections                    int
	Added, Promoted, Removed, FollowerReads int
	Messages, Dropped                       int
	Hash                                    uint64 // of the full history, to prove determinism
}

const ms = 1000 // simulated time is in microseconds

type event struct {
	at  int64
	seq uint64
	fn  func()
}
type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	return h[i].at < h[j].at || (h[i].at == h[j].at && h[i].seq < h[j].seq)
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any     { o := *h; x := o[len(o)-1]; *h = o[:len(o)-1]; return x }

type node struct {
	id     uint64
	fs     *vfs.MemFS
	core   *replica.Core // nil while down
	gen    int           // incremented by each crash
	paused int64         // no progress before this time (GC pause, VM stall)
	dirty  bool          // a Process call is scheduled
	armed  bool          // a disk fault is pending
	period int64         // tick length; differs per node to model clock drift
	joins  bool          // started empty, to be added to the running cluster
	gone   bool          // removed and switched off for good
}

type world struct {
	o       Options
	rng     *rand.Rand
	now     int64
	seq     uint64
	events  eventHeap
	nodes   []*node
	cut     map[[2]uint64]bool // blocked directed links
	calm    bool               // no new faults
	history []lincheck.Op
	written map[uint64]int64 // version -> value, must be a function
	nextVal int64
	lastTrm uint64
	rep     Report
	err     error
}

func (w *world) after(d int64, fn func()) {
	w.seq++
	heap.Push(&w.events, event{w.now + d, w.seq, fn})
}

func (w *world) trace(format string, args ...any) {
	if w.o.Trace != nil {
		w.o.Trace("%8.3fs "+format, append([]any{float64(w.now) / 1e6}, args...)...)
	}
}

func (w *world) fail(format string, args ...any) {
	if w.err == nil {
		w.err = fmt.Errorf(format, args...)
	}
}

func (w *world) runUntil(t int64) {
	for w.err == nil && len(w.events) > 0 && w.events[0].at <= t {
		e := heap.Pop(&w.events).(event)
		w.now = e.at
		e.fn()
	}
	w.now = max(w.now, t)
}

// Run executes one scenario and returns an error describing any violation.
func Run(o Options) (rep Report, err error) {
	w := &world{o: o, rng: rand.New(rand.NewPCG(o.Seed, 0xd15)), cut: map[[2]uint64]bool{}, written: map[uint64]int64{}}
	defer func() {
		if p := recover(); p != nil {
			rep, err = w.rep, fmt.Errorf("panic at %.3fs: %v", float64(w.now)/1e6, p)
		}
	}()
	for i := 1; i <= o.Nodes; i++ {
		w.addNode()
	}
	for _, n := range w.nodes {
		w.start(n)
	}
	clients := make([]*client, o.Clients)
	for i := range clients {
		clients[i] = &client{w: w, id: i, sessions: i%2 == 0, seen: map[string]item{}}
		w.after(w.rng.Int64N(100*ms), clients[i].next)
	}
	if o.FaultMs > 0 {
		w.after(500*ms, w.injectFault)
	}
	if o.ChurnMs > 0 {
		w.after(500*ms, w.churn)
	}
	w.runUntil(o.Duration * ms)

	// Heal everything. The cluster must recover, answer, and converge.
	w.calm = true
	clear(w.cut)
	for _, n := range w.nodes {
		n.fs.Fault, n.armed = nil, false
	}
	w.runUntil(w.now + 6000*ms)
	for _, c := range clients {
		c.stop = true
	}
	w.runUntil(w.now + 6000*ms)
	for _, c := range clients {
		if c.op != nil && w.err == nil {
			w.fail("client %d stuck after faults stopped: %v", c.id, *c.op)
		}
	}
	w.checkConvergence()
	if w.err == nil {
		switch res, detail := lincheck.Check(w.history, 5_000_000); res {
		case lincheck.Violation:
			w.fail("history is not linearizable:\n%s", detail)
		case lincheck.Exhausted:
			w.fail("linearizability check ran out of budget; use fewer operations per key")
		}
	}
	h := fnv.New64a()
	for _, op := range w.history {
		fmt.Fprintln(h, op)
	}
	w.rep.Ops, w.rep.Hash = len(w.history), h.Sum64()
	return w.rep, w.err
}

// ---- nodes ----

func (w *world) addNode() *node {
	n := &node{id: uint64(len(w.nodes) + 1), fs: vfs.NewMemFS(), period: 10*ms + w.rng.Int64N(ms)}
	n.fs.IgnoreSyncs = w.o.LyingFS
	w.nodes = append(w.nodes, n)
	return n
}

func (w *world) start(n *node) {
	if n.gone {
		return
	}
	var members []raft.Member // always as first configured, like real flags
	for i := 1; i <= w.o.Nodes && !n.joins; i++ {
		members = append(members, raft.Member{ID: uint64(i)})
	}
	// Tiny limits so that flushes, compactions, segment rollover, log
	// truncation, snapshots and session eviction all happen constantly.
	core, err := replica.Open(replica.Config{ID: n.id, Members: members, FS: n.fs, Dir: "n",
		Store:         lsm.Options{Inline: true, MemtableSize: 3 << 10, BlockSize: 256, TableSize: 1 << 10, L1Size: 4 << 10, L0Compact: 2, BlockCacheSize: 8 << 10},
		SnapshotTicks: 100, MaxAppendBytes: 300, MaxInflightApps: 4, RetainEntries: 20, RetainBytes: 3 << 10, FlushEntries: 60,
		SegmentSize: 2 << 10, MaxSessions: 6, Seed: w.rng.Uint64()}, &network{w, n})
	if err != nil {
		if n.armed { // the injected disk fault hit during recovery
			w.crash(n)
			return
		}
		w.fail("node %d failed to recover: %v", n.id, err)
		return
	}
	gen := n.gen
	core.SetAsyncSave(func(save func() error, done func(error)) {
		d := w.rng.Int64N(500)
		if w.rng.IntN(10) == 0 {
			d = w.rng.Int64N(60 * ms) // a slow disk
		}
		w.after(d, func() {
			if n.gen != gen {
				return // crashed before the write
			}
			done(save())
			w.kick(n)
		})
	})
	n.core = core
	w.trace("node %d up: %+v", n.id, core.Status())
	w.tick(n, n.gen)
}

func (w *world) tick(n *node, gen int) {
	if n.gen != gen {
		return
	}
	if n.paused <= w.now {
		n.core.Tick()
		w.kick(n)
	}
	w.after(n.period, func() { w.tick(n, gen) })
}

// on runs fn against the node once it is not paused, unless it crashes first.
func (w *world) on(n *node, fn func()) {
	if n.core == nil {
		return
	}
	if n.paused > w.now {
		gen := n.gen
		w.after(n.paused-w.now, func() {
			if n.gen == gen {
				w.on(n, fn)
			}
		})
		return
	}
	fn()
}

// kick schedules Process soon, so that inputs batch up as they do for real.
func (w *world) kick(n *node) {
	if n.dirty || n.core == nil {
		return
	}
	n.dirty = true
	gen := n.gen
	w.after(w.rng.Int64N(ms), func() {
		if n.gen != gen {
			return
		}
		w.on(n, func() {
			n.dirty = false
			w.finish(n, n.core.Process())
		})
	})
}

var errInjected = errors.New("injected I/O error")

func (w *world) finish(n *node, err error) {
	if err != nil {
		// The fault may surface late, after a pause or once faults have ended.
		if !n.armed && !errors.Is(err, errInjected) {
			w.fail("node %d stopped: %v", n.id, err)
			return
		}
		w.crash(n)
		return
	}
	if st := n.core.Status(); st.Role == raft.Leader && st.Term > w.lastTrm {
		w.lastTrm = st.Term
		w.rep.Elections++
		w.trace("node %d leads term %d", n.id, st.Term)
	}
}

func (w *world) crash(n *node) {
	w.rep.Crashes++
	w.trace("node %d crashes", n.id)
	n.core, n.dirty, n.armed, n.fs.Fault, n.paused = nil, false, false, nil, 0
	n.gen++
	n.fs.Crash(w.rng)
	w.after(50*ms+w.rng.Int64N(1500*ms), func() { w.start(n) })
}

// ---- network ----

type network struct {
	w *world
	n *node
}

func (t *network) route(to uint64, deliver func(*node)) {
	w := t.w
	copies := 1
	if w.rng.IntN(100) < w.o.DupPct {
		copies = 2
	}
	for ; copies > 0; copies-- {
		w.rep.Messages++
		if w.cut[[2]uint64{t.n.id, to}] || (!w.calm && w.rng.IntN(100) < w.o.LossPct) {
			w.rep.Dropped++
			continue
		}
		d := 200 + w.rng.Int64N(3*ms)
		if w.rng.IntN(20) == 0 {
			d += w.rng.Int64N(200 * ms) // a straggler, overtaken by later traffic
		}
		w.after(d, func() {
			dst := w.nodes[to-1]
			w.on(dst, func() { deliver(dst) })
		})
	}
}

func (t *network) SetMembers(*raft.Membership) {}

func (t *network) Send(m raft.Message) {
	b := raft.AppendMessage(nil, &m)
	t.route(m.To, func(dst *node) {
		m, err := raft.DecodeMessage(b)
		if err != nil {
			t.w.fail("decode: %v", err)
			return
		}
		dst.core.Step(m)
		t.w.kick(dst)
	})
}

func (t *network) SendSnapshot(m raft.Message, s *lsm.Snapshot, done func(bool)) {
	var buf bytes.Buffer
	_, err := s.WriteTo(&buf)
	s.Close()
	if err != nil {
		t.w.fail("node %d reading snapshot: %v", t.n.id, err)
		return
	}
	t.w.rep.Snapshots++
	t.w.trace("node %d sends snapshot @%d to %d (%d bytes)", t.n.id, m.LogIndex, m.To, buf.Len())
	t.route(m.To, func(dst *node) {
		in, err := dst.core.DB().Stage(bytes.NewReader(buf.Bytes()))
		if err == nil {
			err = dst.core.StepSnapshot(m, in)
		}
		t.w.finish(dst, err)
	})
}

// ---- faults ----

func (w *world) leader() *node {
	var best *node
	var term uint64
	for _, n := range w.nodes {
		if n.core != nil {
			if st := n.core.Status(); st.Role == raft.Leader && st.Term >= term {
				best, term = n, st.Term
			}
		}
	}
	return best
}

func (w *world) injectFault() {
	if w.calm {
		return
	}
	w.after(w.rng.Int64N(2*w.o.FaultMs*ms)+1, w.injectFault)
	n := w.nodes[w.rng.IntN(len(w.nodes))]
	if l := w.leader(); l != nil && w.rng.IntN(2) == 0 {
		n = l // leaders are where the interesting state is
	}
	switch w.rng.IntN(9) {
	case 0:
		if n.core != nil {
			w.crash(n)
		}
	case 1: // everything loses power at once
		for _, n := range w.nodes {
			if n.core != nil {
				w.crash(n)
			}
		}
	case 2, 3: // fail an I/O shortly, so the crash lands mid-operation
		if n.core != nil {
			left := w.rng.IntN(12)
			n.armed = true
			w.rep.DiskFaults++
			n.fs.Fault = func(string, string) error {
				if left--; left < 0 {
					return errInjected
				}
				return nil
			}
		}
	case 4, 5: // partition, symmetric or one-way
		w.rep.Partitions++
		oneWay := w.rng.IntN(3) == 0
		group := map[uint64]bool{n.id: true}
		for len(group) < 1+w.rng.IntN(len(w.nodes)/2) {
			group[uint64(w.rng.IntN(len(w.nodes))+1)] = true
		}
		var keys [][2]uint64
		for a := range w.nodes {
			for b := range w.nodes {
				if x, y := uint64(a+1), uint64(b+1); group[x] && !group[y] {
					keys = append(keys, [2]uint64{x, y})
					if !oneWay {
						keys = append(keys, [2]uint64{y, x})
					}
				}
			}
		}
		for _, k := range keys {
			w.cut[k] = true
		}
		w.trace("partition %v oneWay=%v", keys, oneWay)
		w.after(100*ms+w.rng.Int64N(2000*ms), func() { clear(w.cut); w.trace("partition heals") })
	case 6, 7: // stop the world on one node; its messages queue up
		w.rep.Pauses++
		n.paused = w.now + 50*ms + w.rng.Int64N(1000*ms)
		w.trace("node %d pauses until %.3fs", n.id, float64(n.paused)/1e6)
	case 8:
		if n.core != nil {
			n.core.TransferLeadership()
			w.kick(n)
		}
	}
}

// churn adds and removes nodes the way an operator would: a new node starts
// empty with a new ID, and a removed one is switched off once that is certain,
// if anybody remembers to.
func (w *world) churn() {
	if w.calm {
		return
	}
	w.after(w.rng.Int64N(2*w.o.ChurnMs*ms)+1, w.churn)
	l := w.leader()
	if l == nil || l.paused > w.now {
		return
	}
	voters := l.core.Status().Members.Voters()
	if total := len(l.core.Status().Members.Members); total <= 2 || (total < 6 && w.rng.IntN(2) == 0) {
		n := w.addNode()
		n.joins = true
		w.start(n)
		l.core.ChangeMembership(raft.Change{Op: raft.AddLearner, Member: raft.Member{ID: n.id}}, func(_ kv.Result, err error) {
			w.trace("adding node %d: %v", n.id, err)
			if err == nil {
				w.rep.Added++
			} else if !errors.Is(err, replica.ErrUnknown) {
				w.retire(n)
			}
		})
	} else {
		n := w.nodes[voters[w.rng.IntN(len(voters))]-1]
		l.core.ChangeMembership(raft.Change{Op: raft.Remove, Member: raft.Member{ID: n.id}}, func(_ kv.Result, err error) {
			w.trace("removing node %d: %v", n.id, err)
			if err == nil {
				w.rep.Removed++
				if w.rng.IntN(2) == 0 {
					w.retire(n)
				}
			}
		})
	}
	w.kick(l)
}

func (w *world) retire(n *node) {
	n.gone = true
	if n.core != nil {
		// Not at once: this may be running inside a call to some Core.
		w.after(1, func() {
			if n.core != nil {
				w.crash(n)
			}
		})
	}
}

func (w *world) checkConvergence() {
	if w.err != nil {
		return
	}
	l := w.leader()
	if l == nil {
		w.fail("no leader after healing")
		return
	}
	var want []byte
	for _, m := range l.core.Status().Members.Members {
		n := w.nodes[m.ID-1]
		if m.Learner {
			w.fail("node %d was never promoted", n.id)
			return
		}
		if n.joins {
			w.rep.Promoted++
		}
		if n.core == nil {
			w.fail("node %d never came back", n.id)
			return
		}
		s := n.core.DB().Snapshot()
		var buf bytes.Buffer
		if _, err := s.WriteTo(&buf); err != nil {
			w.fail("node %d: %v", n.id, err)
			return
		}
		s.Close()
		if want == nil {
			want = buf.Bytes()
		} else if !bytes.Equal(want, buf.Bytes()) {
			w.fail("leader %d (applied %d) and node %d (applied %d) hold different state after healing",
				l.id, l.core.Status().Applied, n.id, n.core.Status().Applied)
		}
	}
}

// ---- clients ----

type item struct {
	val int64
	ver uint64
}

// client issues one operation at a time. Clients with a session retry until
// they get an answer; the others give up when an outcome is unknown.
type client struct {
	w        *world
	id       int
	sessions bool
	session  uint64
	seq      uint64
	op       *lincheck.Op
	cmd      kv.Command
	maybe    bool // an earlier attempt may have taken effect
	attempt  int  // stale callbacks carry an older number
	target   int
	seen     map[string]item
	stop     bool
}

func (c *client) next() {
	c.op = nil
	if c.stop {
		return
	}
	w := c.w
	key := fmt.Sprintf("k%d", w.rng.IntN(w.o.Keys))
	c.op = &lincheck.Op{Client: c.id, Key: key, Call: w.now}
	c.cmd = kv.Command{Op: kv.OpPut, Key: []byte(key)}
	c.maybe = false
	switch x := w.rng.IntN(100); {
	case c.sessions && (c.session == 0 || x < 2):
		c.cmd = kv.Command{Op: kv.OpRegister}
	case x < 45:
		c.op.Kind, c.cmd.Op = lincheck.Read, 0
	case x < 70:
		c.op.Kind = lincheck.Write
	case x < 78:
		c.op.Kind, c.cmd.Op = lincheck.Delete, kv.OpDelete
	default:
		it := c.seen[key]
		c.op.Kind, c.op.Expect = lincheck.CAS, it.val
		c.cmd.Cond, c.cmd.CondVersion = true, it.ver
	}
	if c.cmd.Op == kv.OpPut {
		w.nextVal++
		c.op.Arg = w.nextVal
		c.cmd.Value = append(binary.BigEndian.AppendUint64(nil, uint64(w.nextVal)), make([]byte, w.rng.IntN(100))...)
	}
	if c.sessions && (c.cmd.Op == kv.OpPut || c.cmd.Op == kv.OpDelete) {
		c.seq++
		c.cmd.Session, c.cmd.Seq = c.session, c.seq
	}
	c.try()
}

func (c *client) retry(move bool) {
	c.w.rep.Retries++
	if move {
		c.target = c.w.rng.IntN(len(c.w.nodes))
	}
	c.attempt++ // the previous attempt's reply or timeout no longer matters
	attempt := c.attempt
	c.w.after(c.w.rng.Int64N(20*ms)+1, func() {
		if c.attempt == attempt {
			c.try()
		}
	})
}

func (c *client) try() {
	w := c.w
	c.attempt++
	attempt := c.attempt
	n := w.nodes[c.target]
	w.trace("client %d attempt %d on node %d: %v", c.id, attempt, n.id, *c.op)
	if n.core == nil {
		c.retry(true)
		return
	}
	// The request is fixed when sent. A paused node may run it long after the
	// client has moved on to something else.
	key, isRead, cmd := []byte(c.op.Key), c.cmd.Op == 0, []byte(nil)
	if !isRead {
		cmd = c.cmd.Encode()
	}
	// reply carries an answer back over a network that may lose it.
	reply := func(fn func()) {
		if !w.calm && w.rng.IntN(100) < w.o.LossPct {
			return
		}
		w.after(w.rng.Int64N(3*ms), func() {
			if c.attempt == attempt {
				fn()
			}
		})
	}
	w.on(n, func() {
		if isRead {
			core, gen := n.core, n.gen
			core.ReadBarrier(func(err error) {
				if err != nil {
					reply(func() { c.retry(true) })
					return
				}
				// The read itself runs a little later on another goroutine.
				w.after(w.rng.Int64N(ms), func() {
					if n.gen == gen {
						w.on(n, func() { c.read(n, key, reply) })
					}
				})
			})
		} else {
			n.core.Propose(cmd, func(r kv.Result, err error) {
				w.trace("client %d attempt %d: node %d says %+v err=%v", c.id, attempt, n.id, r, err)
				reply(func() { c.answer(r, err) })
			})
		}
		w.kick(n)
	})
	w.after(800*ms, func() {
		if c.attempt == attempt {
			c.unknown()
		}
	})
}

func (c *client) read(n *node, key []byte, reply func(func())) {
	if n.core.Status().Role != raft.Leader {
		c.w.rep.FollowerReads++
	}
	s := n.core.DB().Snapshot()
	defer s.Close()
	it, ok, err := kv.Get(s, key)
	if err != nil {
		c.w.fail("read: %v", err)
		return
	}
	var got item
	if ok {
		got = item{int64(binary.BigEndian.Uint64(it.Value)), it.Version}
	}
	reply(func() {
		c.op.Out = got.val
		if ok {
			c.observe(got)
		}
		c.seen[c.op.Key] = got
		c.complete()
	})
}

// observe checks that a version always names the same value.
func (c *client) observe(it item) {
	if v, ok := c.w.written[it.ver]; ok && v != it.val {
		c.w.fail("version %d was seen with values %d and %d", it.ver, v, it.val)
	}
	c.w.written[it.ver] = it.val
}

func (c *client) unknown() {
	if c.cmd.Op != 0 && c.cmd.Op != kv.OpRegister {
		c.maybe = true
		if !c.sessions {
			c.abandon()
			return
		}
	}
	c.retry(true)
}

// abandon records an operation that may or may not have happened.
func (c *client) abandon() {
	c.attempt++
	c.op.Return = lincheck.Pending
	c.w.rep.Unknown++
	c.w.history = append(c.w.history, *c.op)
	c.w.after(1, c.next)
}

func (c *client) complete() {
	c.attempt++
	c.op.Return = c.w.now
	c.w.history = append(c.w.history, *c.op)
	c.w.after(c.w.rng.Int64N(60*ms)+1, c.next)
}

func (c *client) answer(r kv.Result, err error) {
	switch {
	case errors.Is(err, replica.ErrUnknown):
		c.unknown()
		return
	case err != nil: // definitely not applied by this attempt
		c.retry(true)
		return
	}
	switch {
	case c.cmd.Op == kv.OpRegister:
		c.session, c.seq = r.Version, 0
		c.attempt++
		c.w.after(1, c.next)
	case r.Code == kv.SessionExpired:
		c.session = 0
		if c.maybe {
			c.abandon()
		} else {
			c.attempt++
			c.w.after(1, c.next)
		}
	case r.Code == kv.StaleSeq:
		c.w.fail("client %d: seq %d reported stale", c.id, c.seq)
	default:
		c.op.OK = r.Code == kv.OK
		if c.op.OK && c.op.Kind != lincheck.Delete {
			got := item{c.op.Arg, r.Version}
			c.observe(got)
			c.seen[c.op.Key] = got
		} else {
			delete(c.seen, c.op.Key)
		}
		c.complete()
	}
}
