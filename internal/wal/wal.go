// Package wal stores the Raft log and hard state durably.
//
// The log is a sequence of segment files. Each call to Save writes one record
// covering everything passed to it and then fsyncs, so at any moment at most
// one record is not yet durable. That gives recovery a precise rule: a bad
// record with nothing valid after it is a write torn by a crash and is
// dropped; a bad record followed by a valid one can only be corruption of
// data that was already acknowledged, and Open refuses to continue.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"strings"

	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// ErrCorrupt reports damage to data that had been made durable.
var ErrCorrupt = errors.New("wal: corrupt log")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Record: length u32 | crc32c(length, payload) u32 | payload.
// Payload: sequence of (type byte, body) items.
const (
	headerLen = 8

	itemState   = 1 // term, vote
	itemEntries = 2 // count, entries
	itemBase    = 3 // index, term: entries up to index are no longer needed
	itemReset   = 4 // index, term: discard all entries, continue after index
)

// Base is the position preceding the first retained entry.
type Base struct{ Index, Term uint64 }

// State is what Open recovers.
type State struct {
	Hard    raft.HardState
	Base    Base
	Entries []raft.Entry

	// gap is the index before which entries were missing during replay. That
	// is normal when old segments have been deleted, because the record that
	// allowed it is in a later segment, so it is only checked at the end.
	gap uint64
}

type segment struct {
	num  uint64
	last uint64 // highest entry index written to it
}

// WAL is an open log. It is not safe for concurrent use. After any error it
// must be discarded: once fsync fails the kernel may have dropped the dirty
// pages, so retrying could report success for data that is gone.
type WAL struct {
	fs      vfs.FS
	dir     string
	segSize int64

	segs []segment // oldest first; the last is open for append
	f    vfs.File
	size int64
	hard raft.HardState
	base Base
	buf  []byte
	err  error
}

func segName(n uint64) string { return fmt.Sprintf("%016x.wal", n) }

// Open recovers the log in dir, creating it if needed.
func Open(fs vfs.FS, dir string, segmentSize int64) (*WAL, *State, error) {
	if err := fs.MkdirAll(dir); err != nil {
		return nil, nil, err
	}
	w := &WAL{fs: fs, dir: dir, segSize: segmentSize}
	names, err := fs.List(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, n := range names {
		var num uint64
		if strings.HasSuffix(n, ".wal") {
			if _, err := fmt.Sscanf(n, "%016x.wal", &num); err != nil {
				return nil, nil, fmt.Errorf("wal: unexpected file %q", n)
			}
			w.segs = append(w.segs, segment{num: num})
		}
	}
	st := &State{}
	for i := 0; i < len(w.segs); i++ {
		if i > 0 && w.segs[i].num != w.segs[i-1].num+1 {
			return nil, nil, fmt.Errorf("%w: segment %d missing", ErrCorrupt, w.segs[i-1].num+1)
		}
		if err := w.replay(i, st); err != nil {
			return nil, nil, fmt.Errorf("segment %s: %w", segName(w.segs[i].num), err)
		}
	}
	if st.gap > 0 {
		return nil, nil, fmt.Errorf("%w: entries up to %d are missing", ErrCorrupt, st.gap)
	}
	w.hard, w.base = st.Hard, st.Base
	if len(w.segs) == 0 {
		err = w.newSegment(1)
	} else {
		w.f, err = fs.OpenAppend(filepath.Join(dir, segName(w.segs[len(w.segs)-1].num)))
	}
	if err != nil {
		return nil, nil, err
	}
	return w, st, nil
}

func (w *WAL) replay(i int, st *State) error {
	name := filepath.Join(w.dir, segName(w.segs[i].num))
	b, err := vfs.ReadFile(w.fs, name)
	if err != nil {
		return err
	}
	off := 0
	for off < len(b) {
		payload, ok := record(b[off:])
		if !ok {
			break
		}
		if err := w.segs[i].load(payload, st); err != nil {
			return err
		}
		off += headerLen + len(payload)
	}
	w.size = int64(off)
	tail := b[off:]
	last := i == len(w.segs)-1
	if len(tail) == 0 && (off > 0 || !last) {
		return nil
	}
	if !last {
		return fmt.Errorf("%w: bad record at offset %d of a sealed segment", ErrCorrupt, off)
	}
	for j := 1; j < len(tail); j++ {
		if _, ok := record(tail[j:]); ok {
			return fmt.Errorf("%w: bad record at offset %d is followed by a valid one at %d", ErrCorrupt, off, off+j)
		}
	}
	f, err := w.fs.OpenAppend(name)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(int64(off)); err != nil {
		return err
	}
	if off == 0 {
		// Crash while creating the segment: its header never became durable.
		return w.writeHeader(f, st)
	}
	return f.Sync()
}

func record(b []byte) (payload []byte, ok bool) {
	if len(b) < headerLen {
		return nil, false
	}
	n := binary.LittleEndian.Uint32(b)
	if n == 0 || uint64(n) > uint64(len(b)-headerLen) {
		return nil, false
	}
	payload = b[headerLen : headerLen+int(n)]
	return payload, checksum(b[:4], payload) == binary.LittleEndian.Uint32(b[4:])
}

func checksum(length, payload []byte) uint32 {
	return crc32.Update(crc32.Checksum(length, crcTable), crcTable, payload)
}

func (s *segment) load(p []byte, st *State) error {
	d := &raft.Decoder{B: p}
	for len(d.B) > 0 && d.Err == nil {
		t := d.B[0]
		d.B = d.B[1:]
		switch t {
		case itemState:
			st.Hard = raft.HardState{Term: d.Uvarint(), Vote: d.Uvarint()}
		case itemReset:
			st.Base, st.Entries, st.gap = Base{d.Uvarint(), d.Uvarint()}, nil, 0
			s.last = max(s.last, st.Base.Index)
		case itemBase:
			base := Base{d.Uvarint(), d.Uvarint()}
			if base.Index < st.Base.Index {
				break
			}
			if base.Index >= st.gap {
				st.gap = 0
			}
			if n := base.Index - st.Base.Index; n < uint64(len(st.Entries)) {
				st.Entries = st.Entries[n:]
			} else {
				st.Entries = nil
			}
			st.Base = base
		case itemEntries:
			for n := d.Uvarint(); n > 0 && d.Err == nil; n-- {
				e := d.Entry()
				if d.Err != nil {
					break
				}
				s.last = max(s.last, e.Index)
				if e.Index <= st.Base.Index {
					continue
				}
				pos := e.Index - st.Base.Index - 1
				if pos > uint64(len(st.Entries)) {
					st.gap = e.Index - 1
					st.Base, st.Entries, pos = Base{Index: st.gap}, nil, 0
				}
				st.Entries = append(st.Entries[:pos], e)
			}
		default:
			return fmt.Errorf("%w: unknown item %d", ErrCorrupt, t)
		}
	}
	if d.Err != nil {
		return fmt.Errorf("%w: %v", ErrCorrupt, d.Err)
	}
	return nil
}

func item(b []byte, t byte, x, y uint64) []byte {
	return binary.AppendUvarint(binary.AppendUvarint(append(b, t), x), y)
}

// write frames payload, which must start with headerLen spare bytes.
func (w *WAL) write(f vfs.File, rec []byte) error {
	binary.LittleEndian.PutUint32(rec, uint32(len(rec)-headerLen))
	binary.LittleEndian.PutUint32(rec[4:], checksum(rec[:4], rec[headerLen:]))
	if _, err := f.Write(rec); err != nil {
		return err
	}
	w.size += int64(len(rec))
	return f.Sync()
}

func (w *WAL) start() []byte { return append(w.buf[:0], make([]byte, headerLen)...) }

func (w *WAL) commit(rec []byte) error {
	w.buf = rec
	if w.err == nil {
		if w.err = w.write(w.f, rec); w.err == nil && w.size >= w.segSize {
			w.f.Close()
			w.err = w.newSegment(w.segs[len(w.segs)-1].num + 1)
		}
	}
	if cap(w.buf) > 4<<20 {
		w.buf = nil
	}
	return w.err
}

// writeHeader starts a segment with everything needed to do without the ones
// before it.
func (w *WAL) writeHeader(f vfs.File, st *State) error {
	w.size = 0
	rec := item(make([]byte, headerLen), itemState, st.Hard.Term, st.Hard.Vote)
	return w.write(f, item(rec, itemBase, st.Base.Index, st.Base.Term))
}

func (w *WAL) newSegment(num uint64) error {
	f, err := w.fs.Create(filepath.Join(w.dir, segName(num)))
	if err != nil {
		return err
	}
	if err := w.writeHeader(f, &State{Hard: w.hard, Base: w.base}); err != nil {
		return err
	}
	if err := w.fs.SyncDir(w.dir); err != nil {
		return err
	}
	w.f = f
	w.segs = append(w.segs, segment{num: num})
	return nil
}

// Save durably records the hard state and entries. Entries at or below the
// current last index replace it and everything after.
func (w *WAL) Save(hs raft.HardState, entries []raft.Entry) error {
	rec := w.start()
	if hs != w.hard {
		rec = item(rec, itemState, hs.Term, hs.Vote)
		w.hard = hs
	}
	if len(entries) > 0 {
		rec = binary.AppendUvarint(append(rec, itemEntries), uint64(len(entries)))
		for _, e := range entries {
			rec = raft.AppendEntry(rec, e)
		}
		s := &w.segs[len(w.segs)-1]
		s.last = max(s.last, entries[len(entries)-1].Index)
	}
	if len(rec) == headerLen {
		return w.err
	}
	return w.commit(rec)
}

// Reset discards every entry and continues after base. Used once a snapshot at
// base has been installed durably.
func (w *WAL) Reset(base Base) error {
	w.base = base
	if err := w.commit(item(w.start(), itemReset, base.Index, base.Term)); err != nil {
		return err
	}
	return w.trim()
}

// Compact declares entries up to base unnecessary and deletes segments that
// hold nothing newer.
func (w *WAL) Compact(base Base) error {
	if base.Index <= w.base.Index {
		return w.err
	}
	w.base = base
	if len(w.segs) == 1 || w.segs[0].last > base.Index {
		return w.err // nothing to delete; the next segment header records base
	}
	// base must be durable before the entries that imply it disappear.
	if err := w.commit(item(w.start(), itemBase, base.Index, base.Term)); err != nil {
		return err
	}
	return w.trim()
}

func (w *WAL) trim() error {
	for len(w.segs) > 1 && w.segs[0].last <= w.base.Index && w.err == nil {
		if w.err = w.fs.Remove(filepath.Join(w.dir, segName(w.segs[0].num))); w.err == nil {
			w.segs = w.segs[1:]
		}
	}
	return w.err
}

// Segments returns the number of live segment files.
func (w *WAL) Segments() int { return len(w.segs) }

// Close closes the active segment.
func (w *WAL) Close() error { return w.f.Close() }
