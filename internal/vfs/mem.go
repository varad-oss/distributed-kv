package vfs

import (
	"errors"
	"io"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"sync"
)

// ErrCrashed is returned by handles that were open when Crash was called.
var ErrCrashed = errors.New("vfs: file handle lost in crash")

// MemFS is an in-memory filesystem with an explicit durability model:
//
//   - bytes written after the last Sync may be lost, kept, or partially kept;
//   - directory operations after the last SyncDir survive only as a prefix;
//   - Crash applies those losses and invalidates every open handle.
//
// Truncate is modelled as immediately durable; callers only use it to discard
// a torn tail and sync straight afterwards.
type MemFS struct {
	mu      sync.Mutex
	gen     int
	live    map[string]*inode
	durable map[string]*inode
	ops     []dirOp // directory operations not yet synced, in order

	// Fault, if set, may fail an operation ("write", "sync", "create",
	// "rename", "syncdir") before it takes effect.
	Fault func(op, name string) error
	// IgnoreSyncs makes Sync report success without making data durable, like
	// a drive with a lying write cache. Used to prove the simulator notices.
	IgnoreSyncs bool
	// Syncs counts successful file syncs.
	Syncs int
}

type inode struct {
	data   []byte
	synced int
}

type dirOp struct {
	dir    string
	remove string
	add    string
	node   *inode
}

// NewMemFS returns an empty filesystem.
func NewMemFS() *MemFS {
	return &MemFS{live: map[string]*inode{}, durable: map[string]*inode{}}
}

func (m *MemFS) fault(op, name string) error {
	if m.Fault != nil {
		return m.Fault(op, name)
	}
	return nil
}

func (m *MemFS) apply(names map[string]*inode, op dirOp) {
	if op.remove != "" {
		delete(names, op.remove)
	}
	if op.add != "" {
		names[op.add] = op.node
	}
}

func (m *MemFS) do(op dirOp) {
	m.apply(m.live, op)
	m.ops = append(m.ops, op)
}

func notExist(op, name string) error { return &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist} }

func (m *MemFS) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault("create", name); err != nil {
		return nil, err
	}
	n := &inode{}
	m.do(dirOp{dir: filepath.Dir(name), add: name, node: n})
	return &memFile{fs: m, node: n, name: name, gen: m.gen}, nil
}

func (m *MemFS) open(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.live[name]
	if !ok {
		return nil, notExist("open", name)
	}
	return &memFile{fs: m, node: n, name: name, gen: m.gen}, nil
}

func (m *MemFS) Open(name string) (File, error)       { return m.open(name) }
func (m *MemFS) OpenAppend(name string) (File, error) { return m.open(name) }

func (m *MemFS) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.live[name]; !ok {
		return notExist("remove", name)
	}
	m.do(dirOp{dir: filepath.Dir(name), remove: name})
	return nil
}

func (m *MemFS) Rename(o, n string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault("rename", o); err != nil {
		return err
	}
	node, ok := m.live[o]
	if !ok {
		return notExist("rename", o)
	}
	m.do(dirOp{dir: filepath.Dir(n), remove: o, add: n, node: node})
	return nil
}

func (m *MemFS) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for name := range m.live {
		if filepath.Dir(name) == filepath.Clean(dir) {
			out = append(out, filepath.Base(name))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *MemFS) MkdirAll(string) error { return nil }

func (m *MemFS) SyncDir(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fault("syncdir", dir); err != nil {
		return err
	}
	dir = filepath.Clean(dir)
	rest := m.ops[:0]
	for _, op := range m.ops {
		if op.dir == dir {
			m.apply(m.durable, op)
		} else {
			rest = append(rest, op)
		}
	}
	m.ops = rest
	return nil
}

// Crash simulates power loss. rng decides how much unsynced state survives.
func (m *MemFS) Crash(rng *rand.Rand) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gen++
	// Directory updates are journalled in order, so a prefix survives.
	keep := rng.IntN(len(m.ops) + 1)
	for _, op := range m.ops[:keep] {
		m.apply(m.durable, op)
	}
	m.ops = nil
	names := make([]string, 0, len(m.durable))
	for name := range m.durable {
		names = append(names, name)
	}
	sort.Strings(names) // map order must not influence rng consumption
	m.live = make(map[string]*inode, len(m.durable))
	for _, name := range names {
		n := m.durable[name]
		if tail := len(n.data) - n.synced; tail > 0 {
			kept := n.data[:n.synced+rng.IntN(tail+1)]
			kept = append([]byte(nil), kept...)
			// A sector of the unsynced tail may also hold garbage.
			if len(kept) > n.synced && rng.IntN(2) == 0 {
				kept[n.synced+rng.IntN(len(kept)-n.synced)] ^= 0xff
			}
			n = &inode{data: kept}
		}
		n.synced = len(n.data)
		m.live[name] = n
		m.durable[name] = n
	}
}

// Corrupt flips one byte of a file, modelling silent media corruption.
func (m *MemFS) Corrupt(name string, off int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.live[name]
	n.data = append([]byte(nil), n.data...)
	n.data[off] ^= 0xff
}

type memFile struct {
	fs   *MemFS
	node *inode
	name string
	gen  int
}

func (f *memFile) check() error {
	if f.gen != f.fs.gen {
		return ErrCrashed
	}
	return nil
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.check(); err != nil {
		return 0, err
	}
	if err := f.fs.fault("write", f.name); err != nil {
		return 0, err
	}
	f.node.data = append(f.node.data, p...)
	return len(p), nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.check(); err != nil {
		return 0, err
	}
	if off >= int64(len(f.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	if err := f.fs.fault("sync", f.name); err != nil {
		return err
	}
	if !f.fs.IgnoreSyncs {
		f.node.synced = len(f.node.data)
	}
	f.fs.Syncs++
	return nil
}

func (f *memFile) Truncate(size int64) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.check(); err != nil {
		return err
	}
	f.node.data = append([]byte(nil), f.node.data[:size]...)
	f.node.synced = min(f.node.synced, int(size))
	return nil
}

func (f *memFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	return int64(len(f.node.data)), f.check()
}

func (f *memFile) Close() error { return nil }
