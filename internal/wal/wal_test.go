package wal

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// step performs one random operation on both the WAL and the model.
func step(rng *rand.Rand, w *WAL, m *State) error {
	last := m.Base.Index + uint64(len(m.Entries))
	switch r := rng.IntN(20); {
	case r == 0 && len(m.Entries) > 0:
		i := rng.IntN(len(m.Entries))
		b := Base{m.Entries[i].Index, m.Entries[i].Term}
		m.Base, m.Entries = b, append([]raft.Entry(nil), m.Entries[i+1:]...)
		return w.Compact(b)
	case r == 1 && rng.IntN(5) == 0:
		m.Base, m.Entries = Base{last + 10, m.Hard.Term}, nil
		return w.Reset(m.Base)
	default:
		if rng.IntN(4) == 0 {
			m.Hard.Term++
			m.Hard.Vote = rng.Uint64N(4)
		}
		first := last + 1
		if len(m.Entries) > 0 && rng.IntN(5) == 0 { // conflict: overwrite a suffix
			first -= rng.Uint64N(uint64(len(m.Entries)))
		}
		var es []raft.Entry
		for i := rng.Uint64N(5); i > 0; i-- {
			e := raft.Entry{Index: first + uint64(len(es)), Term: m.Hard.Term}
			if n := rng.IntN(60); n > 0 {
				e.Data = make([]byte, n)
			}
			es = append(es, e)
		}
		if len(es) > 0 {
			m.Entries = append(append([]raft.Entry(nil), m.Entries[:first-m.Base.Index-1]...), es...)
		}
		return w.Save(m.Hard, es)
	}
}

// tail returns the entries after index i; entries at or below the model's base
// may legitimately still be on disk because compaction is lazy.
func same(got, want *State) bool {
	if got.Hard != want.Hard || got.Base.Index > want.Base.Index {
		return false
	}
	g := got.Entries
	if skip := want.Base.Index - got.Base.Index; skip > uint64(len(g)) {
		return false
	} else if g = g[skip:]; len(g) == 0 && len(want.Entries) == 0 {
		return true
	}
	return reflect.DeepEqual(g, want.Entries)
}

func TestCrashRecovery(t *testing.T) {
	for seed := range uint64(300) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 0))
			fs := vfs.NewMemFS()
			m, prev := &State{}, &State{}
			for round := range 8 {
				w, got, err := Open(fs, "wal", 1<<10)
				if err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
				// The operation in flight at the crash may or may not have
				// survived; everything before it must have.
				if !same(got, m) && !same(got, prev) {
					t.Fatalf("round %d:\n got %+v\nwant %+v\n  or %+v", round, got, m, prev)
				}
				*m = *got
				left := rng.IntN(120)
				fs.Fault = func(string, string) error {
					if left--; left < 0 {
						return errors.New("power lost")
					}
					return nil
				}
				for err == nil {
					c := *m
					prev = &c
					err = step(rng, w, m)
				}
				if w.Save(raft.HardState{Term: 1 << 40}, nil) == nil {
					t.Fatal("WAL usable after an I/O error")
				}
				fs.Fault = nil
				fs.Crash(rng)
			}
		})
	}
}

func TestCorruptionOfDurableDataIsNotMistakenForATornWrite(t *testing.T) {
	fs := vfs.NewMemFS()
	w, _, err := Open(fs, "wal", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 10; i++ {
		if err := w.Save(raft.HardState{Term: 1}, []raft.Entry{{Index: i, Term: 1, Data: []byte("payload")}}); err != nil {
			t.Fatal(err)
		}
	}
	fs.Corrupt(filepath.Join("wal", segName(1)), 60)
	if _, _, err := Open(fs, "wal", 1<<20); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestSegmentsAreDeleted(t *testing.T) {
	w, _, err := Open(vfs.NewMemFS(), "wal", 512)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 1000; i++ {
		if err := w.Save(raft.HardState{Term: 1}, []raft.Entry{{Index: i, Term: 1, Data: make([]byte, 50)}}); err != nil {
			t.Fatal(err)
		}
	}
	before := w.Segments()
	if err := w.Compact(Base{990, 1}); err != nil {
		t.Fatal(err)
	}
	if w.Segments() > 4 || before < 50 {
		t.Fatalf("segments: %d before, %d after", before, w.Segments())
	}
}

func FuzzOpen(f *testing.F) {
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		fs := vfs.NewMemFS()
		file, _ := fs.Create(filepath.Join("wal", segName(1)))
		_, _ = file.Write(b)
		_, _, _ = Open(fs, "wal", 1<<20)
	})
}
