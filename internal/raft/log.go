package raft

import "fmt"

// raftLog is the in-memory log. Entries before offset have been compacted.
//
//	offset <= applied <= committed <= last,  offset <= stable <= last
type raftLog struct {
	offset     uint64 // index preceding entries[0]
	offsetTerm uint64
	entries    []Entry
	stable     uint64 // last index known durable on this node
	committed  uint64
	applied    uint64
	bytes      int // memory held by entries
}

func size(es []Entry) (n int) {
	for i := range es {
		n += len(es[i].Data) + 40
	}
	return n
}

func (l *raftLog) last() uint64 { return l.offset + uint64(len(l.entries)) }

// term returns the term of entry i, or false if i is outside the log.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.offset:
		return l.offsetTerm, true
	case i < l.offset || i > l.last():
		return 0, false
	}
	return l.entries[i-l.offset-1].Term, true
}

func (l *raftLog) lastTerm() uint64 { t, _ := l.term(l.last()); return t }

func (l *raftLog) matches(index, term uint64) bool {
	t, ok := l.term(index)
	return ok && t == term
}

// slice returns entries (lo, hi]. The result aliases the log but is safe to
// retain: append never writes over existing slots (see truncateAndAppend).
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	a, b := lo-l.offset, hi-l.offset
	return l.entries[a:b:b]
}

// limited returns entries after lo, up to about maxBytes but at least one.
func (l *raftLog) limited(lo, hi uint64, maxBytes int) []Entry {
	es := l.slice(lo, hi)
	size := 0
	for i := range es {
		if size += len(es[i].Data) + 16; size > maxBytes && i > 0 {
			return es[:i:i]
		}
	}
	return es
}

// truncateAndAppend makes entries follow index entries[0].Index-1, dropping
// whatever was there.
func (l *raftLog) truncateAndAppend(entries []Entry) {
	at := entries[0].Index - 1
	if at < l.committed && at < l.last() {
		panic(fmt.Sprintf("raft: truncating to %d below committed %d", at, l.committed))
	}
	if at < l.last() {
		// Messages in flight alias the old array, so do not overwrite it.
		kept := l.entries[:at-l.offset]
		l.entries = append(make([]Entry, 0, len(kept)+len(entries)), kept...)
		l.stable = min(l.stable, at)
		l.bytes = size(l.entries)
	}
	l.entries = append(l.entries, entries...)
	l.bytes += size(entries)
}

func (l *raftLog) commitTo(i uint64) bool {
	if i <= l.committed {
		return false
	}
	if i > l.last() {
		panic(fmt.Sprintf("raft: commit %d past last entry %d", i, l.last()))
	}
	l.committed = i
	return true
}

// upToDate reports whether a log ending at (index, term) is at least as
// complete as this one (Raft §5.4.1).
func (l *raftLog) upToDate(index, term uint64) bool {
	lt := l.lastTerm()
	return term > lt || (term == lt && index >= l.last())
}

// lastWithTermAtMost returns the highest index <= i whose term is <= term. It
// lets either side skip a whole run of conflicting terms per round trip.
func (l *raftLog) lastWithTermAtMost(i, term uint64) (index, t uint64) {
	for i = min(i, l.last()); i > l.offset; i-- {
		if t, _ := l.term(i); t <= term {
			return i, t
		}
	}
	return l.offset, l.offsetTerm
}

func (l *raftLog) compact(i uint64) {
	if i <= l.offset {
		return
	}
	i = min(i, l.applied, l.stable)
	t, ok := l.term(i)
	if !ok || i <= l.offset {
		return
	}
	// Copy so the compacted prefix can be collected.
	l.entries = append([]Entry(nil), l.entries[i-l.offset:]...)
	l.offset, l.offsetTerm, l.bytes = i, t, size(l.entries)
}

// tail returns the lowest index after which at most limit bytes of entries lie.
func (l *raftLog) tail(limit int) uint64 {
	i, left := 0, l.bytes
	for ; i < len(l.entries) && left > limit; i++ {
		left -= size(l.entries[i : i+1])
	}
	return l.offset + uint64(i)
}

func (l *raftLog) restore(index, term uint64) {
	*l = raftLog{offset: index, offsetTerm: term, stable: index, committed: index, applied: index}
}
