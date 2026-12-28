package lsm

import (
	"bytes"
	"slices"
	"time"
)

func now() int64 { return time.Now().UnixNano() }

// output builds a run of tables from sorted internal keys, cutting a new table
// at the target size but never between two versions of one user key.
type output struct {
	db    *DB
	limit uint64
	w     *tableWriter
	num   uint64
	files []*fileMeta
}

func (o *output) add(ik, val []byte) error {
	if o.w != nil && o.w.size() >= o.limit && !bytes.Equal(userKey(ik), o.w.lastUser) {
		if err := o.cut(); err != nil {
			return err
		}
	}
	if o.w == nil {
		o.db.mu.Lock()
		o.num = o.db.nextFile
		o.db.nextFile++
		o.db.mu.Unlock()
		f, err := o.db.fs.Create(o.db.tableName(o.num))
		if err != nil {
			return err
		}
		o.w = newTableWriter(f, &o.db.opts)
	}
	return o.w.add(ik, val)
}

func (o *output) cut() error {
	if o.w == nil {
		return nil
	}
	w := o.w
	o.w = nil
	err := w.finish()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	f := &fileMeta{Num: o.num, Size: w.off, Entries: w.entries, Smallest: w.smallest, Largest: bytes.Clone(w.largest)}
	if f.table, err = openTable(o.db.fs, o.db.tableName(f.Num), f.Num, o.db.cache); err != nil {
		return err
	}
	o.files = append(o.files, f)
	return nil
}

// finish completes the last table and makes all the new names durable.
func (o *output) finish() error {
	if err := o.cut(); err != nil {
		return err
	}
	return o.db.fs.SyncDir(o.db.dir)
}

// discard removes tables that will not be installed.
func (o *output) discard() {
	if o.w != nil {
		o.w.f.Close()
		_ = o.db.fs.Remove(o.db.tableName(o.num))
	}
	for _, f := range o.files {
		f.table.f.Close()
		_ = o.db.fs.Remove(o.db.tableName(f.Num))
	}
}

// install publishes new levels: manifest first, then memory. If edit returns
// false the change is abandoned. The manifest is written without holding mu so
// that reads and writes proceed during its fsyncs.
func (db *DB) install(edit func(m *manifest) bool, commit func()) (bool, error) {
	db.manifest.Lock()
	defer db.manifest.Unlock()
	db.mu.Lock()
	m := &manifest{NextFile: db.nextFile, Applied: db.durable, Levels: db.cur.levels}
	ok := edit(m)
	db.mu.Unlock()
	if !ok {
		return false, nil
	}
	if err := db.saveManifest(m); err != nil {
		return false, err
	}
	v := db.newVersion(m.Levels)
	db.mu.Lock()
	old := db.cur
	db.cur, db.durable = v, m.Applied
	commit()
	db.cond.Broadcast()
	db.mu.Unlock()
	old.unref()
	return true, nil
}

// flushOne writes the oldest immutable memtable to L0.
func (db *DB) flushOne() error {
	db.mu.Lock()
	if len(db.imm) == 0 {
		db.mu.Unlock()
		return nil
	}
	mem, epoch := db.imm[0], db.epoch
	db.mu.Unlock()

	out := &output{db: db, limit: 1 << 62}
	if mem.count > 0 {
		it := mem.iter()
		it.First()
		if err := writeRun(out, it, nil); err != nil {
			return err
		}
		if err := out.finish(); err != nil {
			return err
		}
	}
	ok, err := db.install(func(m *manifest) bool {
		if db.epoch != epoch {
			return false
		}
		m.Levels[0] = append(slices.Clone(out.files), m.Levels[0]...)
		m.Applied = mem.applied
		return true
	}, func() {
		db.imm = slices.Clone(db.imm[1:])
		db.stats.Flushes++
		for _, f := range out.files {
			db.stats.FlushBytes += f.Size
		}
	})
	if err == nil && !ok {
		out.discard()
	}
	return err
}

// writeRun copies the newest version of each key from it to out. Older
// versions are dropped: a Snapshot pins the tables and memtables it was taken
// from, so nothing reads old versions through the new tables. dropTombstone
// says whether a delete marker for a key has nothing left to hide.
func writeRun(out *output, it iterator, dropTombstone func(user []byte) bool) error {
	var last []byte
	for first := true; it.Valid(); it.Next() {
		ik := it.Key()
		u := userKey(ik)
		if !first && bytes.Equal(u, last) {
			continue
		}
		first, last = false, append(last[:0], u...)
		if kindOf(ik) == kindDelete && dropTombstone != nil && dropTombstone(u) {
			continue
		}
		if err := out.add(ik, it.Value()); err != nil {
			return err
		}
	}
	return it.Err()
}

type compaction struct {
	level int            // inputs come from level and level+1
	in    [2][]*fileMeta // newest data first
}

func (db *DB) target(level int) uint64 {
	t := uint64(db.opts.L1Size)
	for ; level > 1; level-- {
		t *= 10
	}
	return t
}

// pick chooses the level furthest over its target, or returns nil. mu held.
func (db *DB) pick() *compaction {
	v := db.cur
	best, level := 1.0, -1
	if s := float64(len(v.levels[0])) / float64(db.opts.L0Compact); s >= best {
		best, level = s, 0
	}
	for l := 1; l < numLevels-1; l++ {
		if s := float64(levelSize(v.levels[l])) / float64(db.target(l)); s > best {
			best, level = s, l
		}
	}
	if level < 0 {
		return nil
	}
	c := &compaction{level: level}
	if level == 0 {
		// All of L0: its tables overlap, so taking a subset could move a
		// newer version of a key below an older one.
		c.in[0] = v.levels[0]
	} else {
		// Round-robin through the key space so that no range is starved.
		files := v.levels[level]
		i := 0
		if cur := db.cursor[level]; cur != nil {
			i = searchFiles(files, cur)
			if i < len(files) && bytes.Equal(files[i].Largest, cur) {
				i++
			}
			i %= len(files)
		}
		c.in[0] = files[i : i+1]
	}
	lo, hi := userKey(c.in[0][0].Smallest), userKey(c.in[0][0].Largest)
	for _, f := range c.in[0][1:] {
		if s := userKey(f.Smallest); bytes.Compare(s, lo) < 0 {
			lo = s
		}
		if l := userKey(f.Largest); bytes.Compare(l, hi) > 0 {
			hi = l
		}
	}
	c.in[1] = overlapping(v.levels[level+1], lo, hi)
	return c
}

// compactOne merges one compaction's inputs into the next level.
func (db *DB) compactOne() error {
	db.mu.Lock()
	c := db.pick()
	if c == nil {
		db.mu.Unlock()
		return nil
	}
	epoch, base := db.epoch, db.cur
	base.refs.Add(1) // keep the inputs open
	db.mu.Unlock()
	defer base.unref()

	out := &output{db: db, limit: uint64(db.opts.TableSize)}
	if c.level > 0 && len(c.in[1]) == 0 {
		out.files = c.in[0] // nothing to merge with: move the table down
	} else {
		var its []iterator
		if c.level == 0 {
			for _, f := range c.in[0] {
				its = append(its, f.table.iter())
			}
		} else {
			its = append(its, &levelIter{files: c.in[0]})
		}
		its = append(its, &levelIter{files: c.in[1]})
		it := newMergeIter(its...)
		it.First()
		deeper := base.levels[min(c.level+2, numLevels):]
		if err := writeRun(out, it, func(u []byte) bool {
			for _, files := range deeper {
				if len(overlapping(files, u, u)) > 0 {
					return false
				}
			}
			return true
		}); err != nil {
			return err
		}
		if err := out.finish(); err != nil {
			return err
		}
	}

	gone := map[uint64]bool{}
	for _, in := range c.in {
		for _, f := range in {
			gone[f.Num] = true
		}
	}
	removed := func(f *fileMeta) bool { return gone[f.Num] }
	ok, err := db.install(func(m *manifest) bool {
		if db.epoch != epoch {
			return false
		}
		// L0 may have gained tables meanwhile; only the inputs are removed.
		m.Levels[c.level] = slices.DeleteFunc(slices.Clone(m.Levels[c.level]), removed)
		next := slices.DeleteFunc(slices.Clone(m.Levels[c.level+1]), removed)
		next = append(next, out.files...)
		slices.SortFunc(next, func(a, b *fileMeta) int { return compareIKeys(a.Smallest, b.Smallest) })
		m.Levels[c.level+1] = next
		return true
	}, func() {
		db.cursor[c.level] = c.in[0][len(c.in[0])-1].Largest
		db.stats.Compactions++
		if len(c.in[1]) > 0 || c.level == 0 {
			for _, f := range out.files {
				db.stats.CompactBytes += f.Size
			}
		}
	})
	if err == nil && !ok && (c.level == 0 || len(c.in[1]) > 0) {
		out.discard()
	}
	return err
}
