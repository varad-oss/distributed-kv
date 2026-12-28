package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// small makes flushes and multi-level compactions frequent.
func small(inline bool) Options {
	return Options{MemtableSize: 4 << 10, BlockSize: 256, TableSize: 2 << 10, L1Size: 8 << 10,
		BlockCacheSize: 16 << 10, L0Compact: 3, Inline: inline}
}

func mustOpen(t testing.TB, fs vfs.FS, o Options) *DB {
	t.Helper()
	db, err := Open(fs, "db", o)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

type val struct {
	v   string
	ver uint64
}
type model map[string]val

func (m model) clone() model {
	c := make(model, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// randBatch mutates m and returns the equivalent batch.
func randBatch(rng *rand.Rand, m model, idx uint64) *Batch {
	b := &Batch{}
	used := map[string]bool{}
	for n := rng.IntN(4); n > 0; n-- {
		k := fmt.Sprintf("key%03d", rng.IntN(300))
		if used[k] {
			continue
		}
		used[k] = true
		if rng.IntN(4) == 0 {
			b.Delete([]byte(k))
			delete(m, k)
		} else {
			v := fmt.Sprintf("%d:%s", idx, strings.Repeat("x", rng.IntN(120)))
			b.Put([]byte(k), []byte(v))
			m[k] = val{v, idx}
		}
	}
	return b
}

func checkEqual(t testing.TB, s *Snapshot, m model) {
	t.Helper()
	for i := 0; i < 300; i++ {
		k := fmt.Sprintf("key%03d", i)
		v, ver, ok, err := s.Get([]byte(k))
		if err != nil {
			t.Fatal(err)
		}
		want, wok := m[k]
		if ok != wok || (ok && (string(v) != want.v || ver != want.ver)) {
			t.Fatalf("get %s: got %q@%d ok=%v, want %+v ok=%v", k, v, ver, ok, want, wok)
		}
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	i := 0
	it := s.Iter(nil, nil)
	for ; it.Valid(); it.Next() {
		if i >= len(keys) || string(it.Key()) != keys[i] || string(it.Value()) != m[keys[i]].v || it.Version() != m[keys[i]].ver {
			t.Fatalf("scan position %d: got %s", i, it.Key())
		}
		i++
	}
	if it.Err() != nil || i != len(keys) {
		t.Fatalf("scan returned %d of %d keys, err=%v", i, len(keys), it.Err())
	}
}

func checkLevels(t testing.TB, db *DB) {
	t.Helper()
	for l, files := range db.cur.levels {
		for i := 1; l > 0 && i < len(files); i++ {
			if bytes.Compare(userKey(files[i-1].Largest), userKey(files[i].Smallest)) >= 0 {
				t.Fatalf("L%d tables %d and %d overlap", l, files[i-1].Num, files[i].Num)
			}
		}
	}
}

// forSeeds runs fn for each seed, in parallel up to GOMAXPROCS.
func forSeeds(t *testing.T, n uint64, fn func(t *testing.T, seed uint64)) {
	for seed := range n {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			fn(t, seed)
		})
	}
}

func TestModel(t *testing.T) {
	forSeeds(t, 20, func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 0))
		db := mustOpen(t, vfs.NewMemFS(), small(true))
		m := model{}
		type pinned struct {
			s *Snapshot
			m model
		}
		var pins []pinned
		for i := uint64(1); i <= 3000; i++ {
			if err := db.Apply(randBatch(rng, m, i), Position{i, 1}); err != nil {
				t.Fatal(err)
			}
			if rng.IntN(300) == 0 {
				pins = append(pins, pinned{db.Snapshot(), m.clone()})
			}
		}
		s := db.Snapshot()
		checkEqual(t, s, m)
		s.Close()
		checkLevels(t, db)
		// Old snapshots are unaffected by everything that happened since.
		for _, p := range pins {
			checkEqual(t, p.s, p.m)
			p.s.Close()
		}
		if st := db.Stats(); st.Compactions == 0 || st.LevelFiles[2] == 0 {
			t.Fatalf("test did not exercise multi-level compaction: %+v", st)
		}
	})
}

// After a crash at any point the DB must equal the model exactly at its
// durable position: no lost, partial or extra batches.
func TestCrashRecovery(t *testing.T) {
	forSeeds(t, 150, func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 1))
		fs := vfs.NewMemFS()
		history := []model{{}}
		for round := 0; round < 5; round++ {
			db := mustOpen(t, fs, small(true))
			pos := db.Durable()
			if pos.Index >= uint64(len(history)) {
				t.Fatalf("seed %d: durable position %d was never applied", seed, pos.Index)
			}
			s := db.Snapshot()
			checkEqual(t, s, history[pos.Index])
			s.Close()
			history = history[:pos.Index+1]
			m := history[pos.Index].clone()
			// Fail at a random I/O so crashes land inside flush and compaction.
			left := rng.IntN(150)
			fs.Fault = func(string, string) error {
				if left--; left < 0 {
					return errors.New("power lost")
				}
				return nil
			}
			for i := pos.Index + 1; i < pos.Index+2000; i++ {
				err := db.Apply(randBatch(rng, m, i), Position{i, 1})
				history = append(history, m.clone())
				if err != nil {
					break
				}
			}
			fs.Fault = nil
			fs.Crash(rng)
		}
	})
}

func TestSnapshotStream(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 7))
	src, m := mustOpen(t, vfs.NewMemFS(), small(true)), model{}
	for i := uint64(1); i <= 2000; i++ {
		if err := src.Apply(randBatch(rng, m, i), Position{i, 3}); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	s := src.Snapshot()
	if _, err := s.WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	fs := vfs.NewMemFS()
	dst := mustOpen(t, fs, small(true))
	for i := uint64(1); i <= 500; i++ { // stale contents that must vanish
		if err := dst.Apply(randBatch(rng, model{}, i), Position{i, 1}); err != nil {
			t.Fatal(err)
		}
	}
	// Damage anywhere must be detected and leave dst untouched.
	for i := 0; i < 200; i++ {
		bad := bytes.Clone(buf.Bytes())
		if i%2 == 0 {
			bad = bad[:rng.IntN(len(bad))]
		} else {
			bad[rng.IntN(len(bad))] ^= 1 << rng.IntN(8)
		}
		if _, err := dst.Stage(bytes.NewReader(bad)); err == nil {
			t.Fatal("damaged stream accepted")
		}
	}
	in, err := dst.Stage(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Commit(); err != nil {
		t.Fatal(err)
	}
	fs.Crash(rng) // Commit must be durable on return
	dst = mustOpen(t, fs, small(true))
	if dst.Durable() != (Position{2000, 3}) {
		t.Fatalf("durable at %+v", dst.Durable())
	}
	s2 := dst.Snapshot()
	checkEqual(t, s2, m)
	names, _ := fs.List("db")
	if want := len(dst.cur.levels[numLevels-1]) + 1; len(names) != want {
		t.Fatalf("%d files on disk, want %d: %v", len(names), want, names)
	}
}

func TestCorruptionIsDetected(t *testing.T) {
	fs := vfs.NewMemFS()
	db := mustOpen(t, fs, Options{Inline: true, BlockCacheSize: 1})
	b := &Batch{}
	for i := 0; i < 1000; i++ {
		b.Put(fmt.Appendf(nil, "k%04d", i), bytes.Repeat([]byte("v"), 50))
	}
	if err := db.Apply(b, Position{1, 1}); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	fs.Corrupt(db.tableName(db.cur.levels[0][0].Num), 100)
	if _, _, _, err := db.Get([]byte("k0001")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("read of a corrupt block returned err=%v", err)
	}
	if _, _, ok, err := db.Get([]byte("k0999")); !ok || err != nil {
		t.Fatalf("read of an intact block: ok=%v err=%v", ok, err)
	}
	fs.Corrupt(filepath.Join("db", manifestName), 5)
	if _, err := Open(fs, "db", Options{Inline: true}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open with a corrupt manifest: %v", err)
	}
}

// Readers race with the writer, flusher, compactor and an ingest. Each batch
// writes the same value to every key, so a torn read shows as a mismatch.
func TestConcurrentReaders(t *testing.T) {
	t.Parallel()
	db, err := Open(vfs.NewMemFS(), "db", small(false))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const keys = 20
	var stop atomic.Bool
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var last uint64
			for !stop.Load() {
				s := db.Snapshot()
				var first string
				n := 0
				for it := s.Iter(nil, nil); it.Valid(); it.Next() {
					if n++; n == 1 {
						first = string(it.Value())
					} else if string(it.Value()) != first {
						t.Errorf("torn batch: %.10q vs %.10q", it.Value(), first)
					}
				}
				if n != 0 && n != keys {
					t.Errorf("snapshot saw %d keys", n)
				}
				if s.Pos.Index < last {
					t.Error("snapshot went backwards")
				}
				last = s.Pos.Index
				s.Close()
			}
		}()
	}
	pos := Position{0, 1}
	for i := 0; i < 1500; i++ {
		pos.Index++
		b := &Batch{}
		for k := 0; k < keys; k++ {
			b.Put(fmt.Appendf(nil, "k%02d", k), fmt.Appendf(nil, "%d%50s", pos.Index, ""))
		}
		if err := db.Apply(b, pos); err != nil {
			t.Fatal(err)
		}
		if i%500 == 499 {
			var buf bytes.Buffer
			s := db.Snapshot()
			s.Pos.Index += 10 // pretend a leader is slightly ahead
			if _, err := s.WriteTo(&buf); err != nil {
				t.Fatal(err)
			}
			s.Close()
			in, err := db.Stage(&buf)
			if err != nil {
				t.Fatal(err)
			}
			if err := in.Commit(); err != nil {
				t.Fatal(err)
			}
			pos.Index += 10
		}
	}
	stop.Store(true)
	wg.Wait()
	if err := db.WaitIdle(); err != nil {
		t.Fatal(err)
	}
	checkLevels(t, db)
}

func TestTombstonesAreReclaimed(t *testing.T) {
	db := mustOpen(t, vfs.NewMemFS(), small(true))
	idx := uint64(0)
	for _, del := range []bool{false, true} {
		for i := 0; i < 2000; i++ {
			idx++
			b := &Batch{}
			if k := fmt.Appendf(nil, "k%05d", i); del {
				b.Delete(k)
			} else {
				b.Put(k, bytes.Repeat([]byte("v"), 40))
			}
			if err := db.Apply(b, Position{idx, 1}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i := 0; i < 400; i++ { // churn one key to drive compaction onwards
		idx++
		b := &Batch{}
		b.Put(fmt.Appendf(nil, "k%05d", i*5), nil)
		_ = db.Apply(b, Position{idx, 1})
	}
	var entries uint64
	for _, l := range db.cur.levels {
		for _, f := range l {
			entries += f.Entries
		}
	}
	if entries > 3000 {
		t.Fatalf("%d entries remain on disk for 400 live keys", entries)
	}
}

func TestBloom(t *testing.T) {
	var hs []uint64
	for i := 0; i < 10000; i++ {
		hs = append(hs, hashKey(fmt.Appendf(nil, "in%d", i)))
	}
	f := buildBloom(hs, 10)
	for _, h := range hs {
		if !bloomMayContain(f, h) {
			t.Fatal("false negative")
		}
	}
	fp := 0
	for i := 0; i < 100000; i++ {
		if bloomMayContain(f, hashKey(fmt.Appendf(nil, "out%d", i))) {
			fp++
		}
	}
	if fp > 1500 { // theory: 0.8-0.9% at 10 bits/key
		t.Fatalf("false positive rate %.2f%%", float64(fp)/1000)
	}
}

func FuzzBlock(f *testing.F) {
	w := &blockWriter{}
	for i := 0; i < 40; i++ {
		w.add(appendIKey(nil, fmt.Appendf(nil, "k%d", i+100), uint64(i), kindSet), []byte("v"))
	}
	b := w.finish()
	f.Add(b[:len(b)-4], []byte("k120"))
	f.Fuzz(func(t *testing.T, b, k []byte) { // must not panic or loop
		it := newBlockIter(b)
		it.SeekGE(seekKey(k, 1))
		for n := 0; it.Valid(); it.Next() {
			if n++; n > len(b) {
				t.Fatal("iterator does not terminate")
			}
		}
		for it.First(); it.Valid(); it.Next() {
		}
	})
}

func FuzzStage(f *testing.F) {
	src := mustOpen(f, vfs.NewMemFS(), small(true))
	b := &Batch{}
	b.Put([]byte("a"), []byte("1"))
	b.Put([]byte("b"), nil)
	_ = src.Apply(b, Position{5, 2})
	var buf bytes.Buffer
	_, _ = src.Snapshot().WriteTo(&buf)
	f.Add(buf.Bytes())
	f.Fuzz(func(t *testing.T, b []byte) {
		if in, err := mustOpen(t, vfs.NewMemFS(), small(true)).Stage(bytes.NewReader(b)); err == nil {
			in.Abort()
		}
	})
}

func benchDB(b *testing.B, n int) *DB {
	db, err := Open(vfs.OS{}, b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	rng := rand.New(rand.NewPCG(1, 1))
	val := bytes.Repeat([]byte("v"), 128)
	for i, k := range rng.Perm(n) {
		bt := &Batch{}
		bt.Put(fmt.Appendf(nil, "key%09d", k), val)
		if err := db.Apply(bt, Position{uint64(i + 1), 1}); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := db.WaitIdle(); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkApply(b *testing.B) {
	db, err := Open(vfs.OS{}, b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	rng := rand.New(rand.NewPCG(1, 1))
	val := bytes.Repeat([]byte("v"), 128)
	b.SetBytes(128 + 12)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bt := &Batch{}
		bt.Put(fmt.Appendf(nil, "key%09d", rng.IntN(10_000_000)), val)
		if err := db.Apply(bt, Position{uint64(i + 1), 1}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	const n = 500_000
	db := benchDB(b, n)
	for name, format := range map[string]string{"hit": "key%09d", "miss": "key%09dx"} {
		b.Run(name, func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				rng := rand.New(rand.NewPCG(rand.Uint64(), 1))
				for pb.Next() {
					_, _, ok, err := db.Get(fmt.Appendf(nil, format, rng.IntN(n)))
					if err != nil || ok != (name == "hit") {
						b.Errorf("ok=%v err=%v", ok, err)
						return
					}
				}
			})
		})
	}
}
