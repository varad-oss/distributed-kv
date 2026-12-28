// Package replica joins the Raft core, the durable log and the storage engine
// into one replica.
//
// Core contains all of the logic and is synchronous: it is driven by explicit
// calls and does its I/O inline. Node wraps it with a goroutine and a clock
// for production; the simulator drives Core directly.
package replica

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"time"

	"github.com/varad-oss/distributed-kv/internal/kv"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/vfs"
	"github.com/varad-oss/distributed-kv/internal/wal"
)

// Errors returned to clients. After ErrNotLeader, ErrOverloaded or ErrLost the
// command was definitely not applied; after ErrUnknown it may have been.
var (
	ErrNotLeader  = raft.ErrNotLeader
	ErrOverloaded = errors.New("replica: overloaded")
	ErrLost       = errors.New("replica: another entry was committed in place of the command")
	ErrUnknown    = errors.New("replica: outcome unknown")
)

// Transport sends messages to peers. Sends must not block and may be dropped.
type Transport interface {
	Send(m raft.Message)
	// SendSnapshot streams s alongside m, then closes s and calls done.
	SendSnapshot(m raft.Message, s *lsm.Snapshot, done func(ok bool))
	// SetMembers announces the membership now in effect.
	SetMembers(m *raft.Membership)
}

// Config configures a replica. Zero tuning fields take defaults.
type Config struct {
	ID uint64
	// Members is the initial membership, the same on every initial node. It is
	// ignored once a change has been recorded, and nil on a node that is to be
	// added to a running cluster.
	Members []raft.Member
	FS      vfs.FS
	Dir     string
	Store   lsm.Options

	ElectionTicks   int
	HeartbeatTicks  int
	SnapshotTicks   int
	MaxAppendBytes  int
	MaxInflightApps int
	MaxPendingBytes int
	MaxPending      int    // proposals waiting to commit before new ones are refused
	RetainEntries   uint64 // log kept behind the durable state for slow followers
	RetainBytes     int    // memory for that log, which overrides RetainEntries
	FlushEntries    uint64 // log length that forces a memtable flush
	SegmentSize     int64
	MaxSessions     int
	Seed            uint64

	// OnSave, if set, observes each durable log write.
	OnSave func(entries int, d time.Duration)
}

func def[T comparable](p *T, v T) {
	var zero T
	if *p == zero {
		*p = v
	}
}

func (c Config) withDefaults() Config {
	def(&c.ElectionTicks, 10)
	def(&c.HeartbeatTicks, 1)
	def(&c.SnapshotTicks, 1200)
	def(&c.MaxAppendBytes, 1<<20)
	def(&c.MaxInflightApps, 64)
	def(&c.MaxPending, 16<<10)
	def(&c.MaxPendingBytes, 64<<20)
	def(&c.RetainEntries, 20_000)
	def(&c.RetainBytes, 32<<20)
	def(&c.FlushEntries, 200_000)
	def(&c.SegmentSize, 64<<20)
	def(&c.MaxSessions, 10_000)
	return c
}

type waiter struct {
	term uint64
	size int
	done func(kv.Result, error)
}

// Core is a replica without a clock or goroutines. It is not safe for
// concurrent use, except for DB, which returns a concurrent-read-safe store.
type Core struct {
	cfg   Config
	raft  *raft.Raft
	log   *wal.WAL
	db    *lsm.DB
	sm    *kv.Machine
	net   Transport
	first uint64 // first log index not compacted

	waiting   map[uint64]waiter // by log index
	pending   int               // bytes in waiting
	members   *raft.Membership  // last given to net
	trimmedAt uint64            // durable index when the log was last trimmed by size
	reads     map[uint64]func(error)
	nextRead  uint64
	staged    *lsm.Ingest
	flushedAt uint64 // applied index at the last forced flush
	err       error

	// snapshotSent receives the outcome of SendSnapshot. It defaults to
	// ReportSnapshot; Node redirects it to its own goroutine.
	snapshotSent func(to uint64, ok bool)

	// startSave, if set, runs save elsewhere and arranges for done to be
	// called with its result back on the Core's goroutine. If nil, saves
	// happen inline.
	startSave func(save func() error, done func(error))
	saving    bool // the log belongs to a running save
}

// Open recovers a replica from cfg.Dir.
func Open(cfg Config, net Transport) (*Core, error) {
	cfg = cfg.withDefaults()
	db, err := lsm.Open(cfg.FS, filepath.Join(cfg.Dir, "store"), cfg.Store)
	if err != nil {
		return nil, err
	}
	log, st, err := wal.Open(cfg.FS, filepath.Join(cfg.Dir, "log"), cfg.SegmentSize)
	if err != nil {
		db.Close()
		return nil, err
	}
	c := &Core{cfg: cfg, log: log, db: db, net: net, waiting: map[uint64]waiter{}, reads: map[uint64]func(error){}}
	c.snapshotSent = c.ReportSnapshot
	if err := c.recover(st); err != nil {
		db.Close()
		log.Close()
		return nil, err
	}
	return c, nil
}

func (c *Core) recover(st *wal.State) error {
	pos := c.db.Durable()
	if pos.Index < st.Base.Index {
		return fmt.Errorf("replica: store is at %d but the log starts after %d", pos.Index, st.Base.Index)
	}
	i := pos.Index - st.Base.Index
	inLog := pos == lsm.Position(st.Base) ||
		(i > 0 && i <= uint64(len(st.Entries)) && st.Entries[i-1].Term == pos.Term)
	if !inLog {
		// A snapshot was installed and the crash came before the log was
		// reset to follow it. The snapshot is committed state, so it wins.
		st.Base, st.Entries = wal.Base(pos), nil
		if err := c.log.Reset(st.Base); err != nil {
			return err
		}
	}
	var err error
	if c.sm, err = kv.New(c.db, c.cfg.MaxSessions); err != nil {
		return err
	}
	c.first, c.flushedAt = st.Base.Index+1, pos.Index
	members, err := kv.Members(c.db)
	if err != nil {
		return err
	}
	if members == nil {
		members = &raft.Membership{Members: slices.Clone(c.cfg.Members)}
		slices.SortFunc(members.Members, func(a, b raft.Member) int { return cmp.Compare(a.ID, b.ID) })
	}
	c.raft, err = raft.New(raft.Config{ID: c.cfg.ID, Members: members,
		ElectionTicks: c.cfg.ElectionTicks, HeartbeatTicks: c.cfg.HeartbeatTicks, SnapshotTicks: c.cfg.SnapshotTicks,
		MaxAppendBytes: c.cfg.MaxAppendBytes, MaxInflightApps: c.cfg.MaxInflightApps, Seed: c.cfg.Seed,
		Hard: st.Hard, Offset: st.Base.Index, OffsetTerm: st.Base.Term, Entries: st.Entries, Applied: pos.Index})
	if err == nil {
		c.announce()
	}
	return err
}

func (c *Core) announce() {
	if m := c.raft.Members(); m != c.members {
		c.members = m
		c.net.SetMembers(m)
	}
}

// Tick advances logical time.
func (c *Core) Tick() {
	c.raft.Tick()
	if id := c.raft.ReadyLearner(); id != 0 {
		// Nobody waits for this. If it fails it is tried again.
		if index, _, err := c.raft.ProposeChange(raft.Change{Op: raft.Promote, Member: raft.Member{ID: id}}); err == nil {
			c.displace(index)
		}
	}
}

// Step handles a message other than a snapshot.
func (c *Core) Step(m raft.Message) {
	if m.Type != raft.MsgSnap {
		c.raft.Step(m)
	}
}

// StepSnapshot handles a snapshot message whose contents were staged as in, and
// takes ownership of in. If a save is in progress installation waits for it.
func (c *Core) StepSnapshot(m raft.Message, in *lsm.Ingest) error {
	meta := raft.SnapshotMeta(in.Pos)
	if m.Type != raft.MsgSnap || meta != (raft.SnapshotMeta{Index: m.LogIndex, Term: m.LogTerm}) {
		in.Abort()
		return nil
	}
	before := c.raft.PendingSnapshot()
	c.raft.Step(m)
	if after := c.raft.PendingSnapshot(); after == before || *after != meta {
		in.Abort() // not needed, or not from a current leader
	} else {
		if c.staged != nil {
			c.staged.Abort() // superseded before it could be installed
		}
		c.staged = in
	}
	return c.Process()
}

// ReportSnapshot forwards the outcome of SendSnapshot.
func (c *Core) ReportSnapshot(to uint64, ok bool) { c.raft.ReportSnapshot(to, ok) }

// Propose replicates a command. done is called exactly once, from Process or
// Close, or immediately if the command cannot be accepted.
func (c *Core) Propose(cmd []byte, done func(kv.Result, error)) {
	if len(c.waiting) >= c.cfg.MaxPending || (c.pending > 0 && c.pending+len(cmd) > c.cfg.MaxPendingBytes) || c.db.Throttled() {
		done(kv.Result{}, ErrOverloaded)
		return
	}
	index, term, err := c.raft.Propose(cmd)
	if err != nil {
		done(kv.Result{}, err)
		return
	}
	c.displace(index)
	c.waiting[index] = waiter{term, len(cmd), done}
	c.pending += len(cmd)
}

// ChangeMembership adds or removes a node. done is called as for Propose; the
// change is in force for good once it reports success. Added nodes are promoted
// from learner to voter without further calls.
func (c *Core) ChangeMembership(ch raft.Change, done func(kv.Result, error)) {
	index, term, err := c.raft.ProposeChange(ch)
	if err != nil {
		done(kv.Result{}, err)
		return
	}
	c.displace(index)
	c.waiting[index] = waiter{term, 0, done}
}

// displace answers a proposal whose slot at index is being reused. Our earlier
// entry there was truncated, but only here: peers that still hold it could yet
// elect a leader that commits it.
func (c *Core) displace(index uint64) {
	if old, ok := c.take(index); ok {
		old.done(kv.Result{}, ErrUnknown)
	}
}

func (c *Core) take(index uint64) (waiter, bool) {
	w, ok := c.waiting[index]
	if ok {
		delete(c.waiting, index)
		c.pending -= w.size
	}
	return w, ok
}

// ReadBarrier works on any replica that knows a leader. It calls done(nil) once the local store reflects every write that
// completed before this call, making a following read linearizable.
func (c *Core) ReadBarrier(done func(error)) {
	c.nextRead++
	if err := c.raft.ReadIndex(c.nextRead); err != nil {
		done(err)
		return
	}
	c.reads[c.nextRead] = done
}

// Process performs all outstanding work: persisting, sending, applying and
// answering clients. An error is fatal to the replica.
func (c *Core) Process() error {
	for c.err == nil {
		rd, ok := c.raft.Ready()
		if !ok {
			break
		}
		if c.err = c.handle(rd); c.err == nil {
			c.raft.Advance(rd)
		}
		c.announce()
	}
	if c.err == nil {
		c.err = c.compact()
	}
	return c.err
}

func (c *Core) handle(rd raft.Ready) error {
	c.announce() // so that a new peer can be sent to
	c.send(rd.Messages)
	if rd.Save != nil {
		if err := c.save(rd.Save); err != nil {
			return err
		}
	}
	for _, e := range rd.Committed {
		res, err := c.sm.Apply(e)
		if err != nil {
			return fmt.Errorf("replica: applying entry %d: %w", e.Index, err)
		}
		if w, ok := c.take(e.Index); ok {
			if w.term == e.Term {
				w.done(res, nil)
			} else {
				w.done(kv.Result{}, ErrLost)
			}
		}
	}
	for _, r := range rd.Reads {
		// Entries up to r.Index were committed when the read was registered,
		// and everything committed has just been applied.
		if done, ok := c.reads[r.ID]; ok {
			delete(c.reads, r.ID)
			if r.OK {
				done(nil)
			} else {
				done(ErrNotLeader)
			}
		}
	}
	return nil
}

func (c *Core) save(s *raft.Save) error {
	if s.Snapshot != nil { // rare, so simply done inline
		if err := c.install(*s.Snapshot); err != nil {
			return err
		}
	}
	write := func() error {
		start := time.Now()
		err := c.log.Save(s.Hard, s.Entries)
		if err == nil && c.cfg.OnSave != nil {
			c.cfg.OnSave(len(s.Entries), time.Since(start))
		}
		return err
	}
	done := func(err error) {
		c.saving = false
		if err == nil {
			c.send(c.raft.Saved(s))
		} else if c.err == nil {
			c.err = err
		}
	}
	c.saving = true
	if c.startSave != nil {
		c.startSave(write, done)
		return nil
	}
	done(write())
	return c.err
}

func (c *Core) send(ms []raft.Message) {
	for _, m := range ms {
		if m.Type != raft.MsgSnap {
			c.net.Send(m)
			continue
		}
		s := c.db.Snapshot()
		if s.Pos != (lsm.Position{Index: m.LogIndex, Term: m.LogTerm}) {
			panic(fmt.Sprintf("replica: store at %+v, raft applied %d", s.Pos, m.LogIndex))
		}
		to := m.To
		c.net.SendSnapshot(m, s, func(ok bool) { c.snapshotSent(to, ok) })
	}
}

func (c *Core) install(meta raft.SnapshotMeta) error {
	in := c.staged
	c.staged = nil
	if err := in.Commit(); err != nil {
		return err
	}
	if err := c.log.Reset(wal.Base(meta)); err != nil {
		return err
	}
	c.first, c.flushedAt = meta.Index+1, meta.Index
	c.abandon(meta.Index) // applied or overwritten without us seeing which
	return c.sm.Reload()
}

// abandon answers ErrUnknown to proposals up to index, in log order.
func (c *Core) abandon(index uint64) {
	for _, i := range slices.Sorted(maps.Keys(c.waiting)) {
		if i <= index {
			w, _ := c.take(i)
			w.done(kv.Result{}, ErrUnknown)
		}
	}
}

// compact trims the log behind the store's durable position, and forces a
// flush if that position has fallen too far behind.
func (c *Core) compact() error {
	applied, durable := c.db.Applied().Index, c.db.Durable().Index
	if applied > max(durable, c.flushedAt)+c.cfg.FlushEntries {
		c.flushedAt = applied
		if err := c.db.Flush(); err != nil {
			return err
		}
		durable = c.db.Durable().Index
	}
	if c.saving {
		return nil
	}
	// Trim in steps, because each one copies the retained tail: when half as
	// many entries again have built up, or by size once per flush at most.
	target := uint64(0)
	if applied > c.cfg.RetainEntries {
		target = min(durable, applied-c.cfg.RetainEntries)
	}
	bySize := c.raft.LogBytes() > c.cfg.RetainBytes && durable != c.trimmedAt
	if bySize {
		c.trimmedAt = durable
		target = max(target, min(durable, c.raft.LogTail(c.cfg.RetainBytes)))
	}
	if target < c.first || (!bySize && target < c.first+c.cfg.RetainEntries/2) {
		return nil
	}
	meta := c.raft.Compact(target)
	c.first = meta.Index + 1
	return c.log.Compact(wal.Base(meta))
}

// TransferLeadership asks another replica to take over, best effort.
func (c *Core) TransferLeadership() { c.raft.TransferLeadership() }

// SetAsyncSave makes the Core hand log writes to start, which must run save and
// later call done with its result from the goroutine that owns the Core. At
// most one save is outstanding.
func (c *Core) SetAsyncSave(start func(save func() error, done func(error))) { c.startSave = start }

// Status returns the Raft status.
func (c *Core) Status() raft.Status { return c.raft.Status() }

// DB returns the store.
func (c *Core) DB() *lsm.DB { return c.db }

// Close answers every waiting client with ErrUnknown and releases files.
func (c *Core) Close() error {
	c.abandon(math.MaxUint64)
	for i, done := range c.reads {
		delete(c.reads, i)
		done(ErrNotLeader)
	}
	return errors.Join(c.db.Close(), c.log.Close())
}
