// Package lsm is a log-structured merge tree built to sit under a replicated
// log.
//
// It has no write-ahead log of its own. The caller applies batches tagged with
// their position in an external durable log (here, Raft's). Every flush records
// the position it covers in the same atomic manifest update that publishes the
// new table, so after a crash the caller replays its log from DurablePosition.
// This gives one fsync per write instead of two.
package lsm

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// ErrClosed is returned after Close.
var ErrClosed = errors.New("lsm: closed")

// Position identifies an entry in the external log.
type Position struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
}

// Options tunes a DB. Zero fields take defaults.
type Options struct {
	MemtableSize    int // flush threshold in bytes
	BlockSize       int
	BloomBitsPerKey int
	BlockCacheSize  int
	TableSize       int // target size of compaction outputs
	L0Compact       int // L0 tables that trigger compaction
	L0Slow          int // L0 tables at which Throttled reports true
	L0Stop          int // L0 tables at which Apply blocks
	MaxImmutable    int // unflushed memtables at which Apply blocks
	L1Size          int // target bytes in L1; each deeper level is 10x larger

	// Inline runs flushes and compactions inside Apply instead of on
	// background goroutines, making the DB fully deterministic.
	Inline bool
}

func def(p *int, v int) {
	if *p == 0 {
		*p = v
	}
}

func (o Options) withDefaults() Options {
	def(&o.MemtableSize, 16<<20)
	def(&o.BlockSize, 4<<10)
	def(&o.BloomBitsPerKey, 10)
	def(&o.BlockCacheSize, 64<<20)
	def(&o.TableSize, 8<<20)
	def(&o.L0Compact, 4)
	def(&o.L0Slow, 12)
	def(&o.L0Stop, 20)
	def(&o.MaxImmutable, 4)
	def(&o.L1Size, 64<<20)
	return o
}

type lookup struct {
	value []byte
	seq   uint64
	kind  kind
}

// Batch is a set of writes applied atomically. A key may appear at most once.
type Batch struct{ ops []batchOp }

type batchOp struct {
	key, val []byte
	kind     kind
}

// Put and Delete retain their arguments; the caller must not modify them.
func (b *Batch) Put(key, val []byte) { b.ops = append(b.ops, batchOp{key, val, kindSet}) }
func (b *Batch) Delete(key []byte)   { b.ops = append(b.ops, batchOp{key, nil, kindDelete}) }
func (b *Batch) Reset()              { b.ops = b.ops[:0] }

// DB is a single-writer, many-reader store.
type DB struct {
	fs    vfs.FS
	dir   string
	opts  Options
	cache *blockCache

	mu       sync.Mutex
	cond     *sync.Cond // signalled on any state change below
	mem      *memtable
	imm      []*memtable // oldest first
	cur      *version
	durable  Position
	applied  Position
	nextFile uint64
	epoch    uint64 // bumped by Ingest.Commit to void in-flight background work
	cursor   [numLevels][]byte
	err      error // sticky background failure
	closed   bool
	wg       sync.WaitGroup
	manifest sync.Mutex // serialises manifest writes; taken before mu

	stats Stats
}

// Stats are cumulative counters plus current shape.
type Stats struct {
	Flushes, Compactions       uint64
	FlushBytes, CompactBytes   uint64
	StallNanos                 uint64
	MemtableBytes              int64
	Immutable                  int
	LevelFiles                 [numLevels]int
	LevelBytes                 [numLevels]uint64
	CacheHits, CacheMisses     uint64
	AppliedIndex, DurableIndex uint64
}

// Open opens or creates a DB in dir.
func Open(fs vfs.FS, dir string, opts Options) (*DB, error) {
	db := &DB{fs: fs, dir: dir, opts: opts.withDefaults(), mem: newMemtable()}
	db.cond = sync.NewCond(&db.mu)
	db.cache = newBlockCache(db.opts.BlockCacheSize)
	if err := fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	m, err := db.loadManifest()
	if err != nil {
		return nil, err
	}
	if err := db.removeOrphans(m); err != nil {
		return nil, err
	}
	for _, l := range m.Levels {
		for _, f := range l {
			if f.table, err = openTable(fs, db.tableName(f.Num), f.Num, db.cache); err != nil {
				return nil, err
			}
		}
	}
	db.nextFile, db.durable, db.applied, db.mem.applied = m.NextFile, m.Applied, m.Applied, m.Applied
	db.cur = db.newVersion(m.Levels)
	if !db.opts.Inline {
		db.wg.Add(2)
		go db.background(func() bool { return len(db.imm) > 0 }, db.flushOne)
		go db.background(func() bool { return db.pick() != nil }, db.compactOne)
	}
	return db, nil
}

// background runs work whenever ready (called with mu held) says so.
func (db *DB) background(ready func() bool, work func() error) {
	defer db.wg.Done()
	for {
		db.mu.Lock()
		for !db.closed && db.err == nil && !ready() {
			db.cond.Wait()
		}
		stop := db.closed || db.err != nil
		db.mu.Unlock()
		if stop {
			return
		}
		if err := work(); err != nil {
			db.fail(err)
		}
	}
}

func (db *DB) fail(err error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.err == nil {
		db.err = err
	}
	db.cond.Broadcast()
}

// Apply writes a batch at log position pos, which must be past every earlier
// one. An empty batch still advances the position. Apply does not fsync. It
// blocks while background work is too far behind; that stalls the caller's
// apply loop, which is the intended backpressure of last resort.
//
// Any error is permanent: the DB can no longer be written.
func (db *DB) Apply(b *Batch, pos Position) error {
	db.mu.Lock()
	if pos.Index <= db.applied.Index || pos.Index > maxSeq {
		db.mu.Unlock()
		return fmt.Errorf("lsm: apply at %d after %d", pos.Index, db.applied.Index)
	}
	mem := db.mem
	db.mu.Unlock()

	// Readers use sequence numbers up to db.applied, so these entries stay
	// invisible until it advances: the batch appears atomically.
	for _, op := range b.ops {
		mem.add(appendIKey(make([]byte, 0, len(op.key)+trailerLen), op.key, pos.Index, op.kind), op.val)
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	db.applied, mem.applied = pos, pos
	if mem.size.Load() >= int64(db.opts.MemtableSize) {
		db.rotate()
	}
	if !db.opts.Inline {
		db.stall()
	}
	return db.usable()
}

func (db *DB) usable() error {
	if db.err != nil {
		return db.err
	}
	if db.closed {
		return ErrClosed
	}
	return nil
}

func (db *DB) stall() {
	blocked := func() bool {
		return !db.closed && db.err == nil &&
			(len(db.imm) >= db.opts.MaxImmutable || len(db.cur.levels[0]) >= db.opts.L0Stop)
	}
	if blocked() {
		start := now()
		for blocked() {
			db.cond.Wait()
		}
		db.stats.StallNanos += uint64(now() - start)
	}
}

// rotate freezes the memtable and hands it to the flusher. mu must be held.
func (db *DB) rotate() {
	db.imm = append(slices.Clip(db.imm), db.mem)
	next := newMemtable()
	next.applied = db.mem.applied
	db.mem = next
	db.cond.Broadcast()
	if db.opts.Inline {
		db.mu.Unlock()
		err := db.drain()
		db.mu.Lock()
		if err != nil && db.err == nil {
			db.err = err
		}
	}
}

func (db *DB) drain() error {
	for {
		db.mu.Lock()
		flush, compact := len(db.imm) > 0, db.pick() != nil
		db.mu.Unlock()
		switch {
		case flush:
			if err := db.flushOne(); err != nil {
				return err
			}
		case compact:
			if err := db.compactOne(); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

// Flush freezes the current memtable so that its contents, and the log
// position they cover, become durable soon (immediately if Inline).
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.applied != db.durable && (len(db.imm) == 0 || db.mem.count > 0) {
		db.rotate()
	}
	return db.usable()
}

// WaitIdle blocks until no flush or compaction is pending.
func (db *DB) WaitIdle() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.usable() == nil && (len(db.imm) > 0 || db.pick() != nil) {
		db.cond.Wait()
	}
	return db.usable()
}

// Applied is the position of the last applied batch.
func (db *DB) Applied() Position { db.mu.Lock(); defer db.mu.Unlock(); return db.applied }

// Durable is the position up to which state survives a crash without the log.
func (db *DB) Durable() Position { db.mu.Lock(); defer db.mu.Unlock(); return db.durable }

// Throttled reports that background work is falling behind and new load should
// be refused before Apply is forced to block.
func (db *DB) Throttled() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return len(db.imm) >= max(1, db.opts.MaxImmutable-1) || len(db.cur.levels[0]) >= db.opts.L0Slow
}

// Snapshot is a consistent, immutable view of the DB. It must be closed.
type Snapshot struct {
	mems []*memtable // newest first
	ver  *version
	Pos  Position
	once sync.Once
}

// Snapshot pins the current state. It costs a few pointers, but keeps the
// memtables and tables it refers to alive until closed.
func (db *DB) Snapshot() *Snapshot {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := &Snapshot{ver: db.cur, Pos: db.applied, mems: make([]*memtable, 0, len(db.imm)+1)}
	s.mems = append(s.mems, db.mem)
	for i := len(db.imm) - 1; i >= 0; i-- {
		s.mems = append(s.mems, db.imm[i])
	}
	s.ver.refs.Add(1)
	return s
}

// Close releases the snapshot.
func (s *Snapshot) Close() { s.once.Do(s.ver.unref) }

// Get returns the value of key and the log index that wrote it. The returned
// slice must not be modified.
func (s *Snapshot) Get(key []byte) (val []byte, version uint64, ok bool, err error) {
	seek := seekKey(key, s.Pos.Index)
	for _, m := range s.mems {
		if r, found := m.get(key, seek); found {
			return r.value, r.seq, r.kind == kindSet, nil
		}
	}
	r, found, err := s.ver.get(key, seek)
	if err != nil || !found {
		return nil, 0, false, err
	}
	return r.value, r.seq, r.kind == kindSet, nil
}

// Get reads key from the latest state.
func (db *DB) Get(key []byte) (val []byte, version uint64, ok bool, err error) {
	s := db.Snapshot()
	defer s.Close()
	return s.Get(key)
}

// Iter walks live keys in order.
type Iter struct {
	in    iterator
	upper []byte
	seq   uint64
	key   []byte
	valid bool
	skip  bool
}

// Iter returns an iterator over [lower, upper). A nil upper means no bound.
// The snapshot must stay open while it is used.
func (s *Snapshot) Iter(lower, upper []byte) *Iter {
	its := make([]iterator, 0, len(s.mems)+len(s.ver.levels[0])+numLevels)
	for _, m := range s.mems {
		its = append(its, m.iter())
	}
	for _, f := range s.ver.levels[0] {
		its = append(its, f.table.iter())
	}
	for _, files := range s.ver.levels[1:] {
		if len(files) > 0 {
			its = append(its, &levelIter{files: files})
		}
	}
	it := &Iter{in: newMergeIter(its...), upper: upper, seq: s.Pos.Index}
	it.in.SeekGE(seekKey(lower, math.MaxUint64>>8))
	it.settle()
	return it
}

func (it *Iter) settle() {
	it.valid = false
	for ; it.in.Valid(); it.in.Next() {
		ik := it.in.Key()
		if seqOf(ik) > it.seq {
			continue // newer than the snapshot
		}
		u := userKey(ik)
		if it.skip && string(u) == string(it.key) {
			continue // older version of a key already handled
		}
		if it.upper != nil && string(u) >= string(it.upper) {
			return
		}
		it.key, it.skip = append(it.key[:0], u...), true
		if kindOf(ik) == kindSet {
			it.valid = true
			return
		}
	}
}

func (it *Iter) Next()           { it.in.Next(); it.settle() }
func (it *Iter) Valid() bool     { return it.valid }
func (it *Iter) Key() []byte     { return it.key }
func (it *Iter) Value() []byte   { return it.in.Value() }
func (it *Iter) Version() uint64 { return seqOf(it.in.Key()) }
func (it *Iter) Err() error      { return it.in.Err() }

// Stats returns a copy of the counters.
func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := db.stats
	s.MemtableBytes, s.Immutable = db.mem.size.Load(), len(db.imm)
	for i, l := range db.cur.levels {
		s.LevelFiles[i], s.LevelBytes[i] = len(l), levelSize(l)
	}
	s.CacheHits, s.CacheMisses = db.cache.hits.Load(), db.cache.misses.Load()
	s.AppliedIndex, s.DurableIndex = db.applied.Index, db.durable.Index
	return s
}

// Close stops background work. It does not flush: unflushed batches are still
// in the external log. Snapshots must be closed first.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	db.wg.Wait()
	for _, l := range db.cur.levels {
		for _, f := range l {
			f.table.f.Close()
		}
	}
	return nil
}
