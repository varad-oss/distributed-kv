package lsm

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/varad-oss/distributed-kv/internal/vfs"
)

const numLevels = 7

type fileMeta struct {
	Num      uint64 `json:"num"`
	Size     uint64 `json:"size"`
	Entries  uint64 `json:"entries"`
	Smallest []byte `json:"smallest"` // internal keys
	Largest  []byte `json:"largest"`

	table *table
	refs  atomic.Int32 // number of versions containing the file
}

func (f *fileMeta) overlaps(lo, hi []byte) bool { // user keys, inclusive
	return bytes.Compare(userKey(f.Largest), lo) >= 0 && bytes.Compare(userKey(f.Smallest), hi) <= 0
}

// version is an immutable set of tables. Readers hold a reference while they
// use it; a table is deleted once no version contains it.
type version struct {
	// levels[0] is ordered newest first and its tables may overlap. Deeper
	// levels are ordered by key and no user key appears in two tables.
	levels [numLevels][]*fileMeta
	refs   atomic.Int32
	db     *DB
}

func (db *DB) newVersion(levels [numLevels][]*fileMeta) *version {
	v := &version{levels: levels, db: db}
	v.refs.Store(1)
	for _, l := range levels {
		for _, f := range l {
			f.refs.Add(1)
		}
	}
	return v
}

func (v *version) unref() {
	if v.refs.Add(-1) > 0 {
		return
	}
	for _, l := range v.levels {
		for _, f := range l {
			if f.refs.Add(-1) == 0 {
				f.table.f.Close()
				// Failure only leaks the file; Open removes orphans.
				_ = v.db.fs.Remove(v.db.tableName(f.Num))
			}
		}
	}
}

func levelSize(files []*fileMeta) (n uint64) {
	for _, f := range files {
		n += f.Size
	}
	return n
}

// searchFiles returns the first table of a sorted level whose largest key >= k.
func searchFiles(files []*fileMeta, k []byte) int {
	return sort.Search(len(files), func(i int) bool { return compareIKeys(files[i].Largest, k) >= 0 })
}

func overlapping(files []*fileMeta, lo, hi []byte) (out []*fileMeta) {
	for _, f := range files {
		if f.overlaps(lo, hi) {
			out = append(out, f)
		}
	}
	return out
}

func (v *version) get(user, seek []byte) (lookup, bool, error) {
	h := hashKey(user)
	for _, f := range v.levels[0] {
		if f.overlaps(user, user) {
			if r, ok, err := f.table.get(user, seek, h); ok || err != nil {
				return r, ok, err
			}
		}
	}
	for _, files := range v.levels[1:] {
		if i := searchFiles(files, seek); i < len(files) && files[i].overlaps(user, user) {
			if r, ok, err := files[i].table.get(user, seek, h); ok || err != nil {
				return r, ok, err
			}
		}
	}
	return lookup{}, false, nil
}

// manifest is the root of the on-disk state. It is small (one entry per
// table), so each change rewrites it whole and swaps it in with a rename.
type manifest struct {
	NextFile uint64                 `json:"next_file"`
	Applied  Position               `json:"applied"`
	Levels   [numLevels][]*fileMeta `json:"levels"`
}

const manifestName = "MANIFEST"

func (db *DB) tableName(num uint64) string {
	return filepath.Join(db.dir, fmt.Sprintf("%08d.sst", num))
}

func (db *DB) saveManifest(m *manifest) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return vfs.WriteFileAtomic(db.fs, filepath.Join(db.dir, manifestName),
		binary.LittleEndian.AppendUint32(body, crc(body)))
}

func (db *DB) loadManifest() (*manifest, error) {
	b, err := vfs.ReadFile(db.fs, filepath.Join(db.dir, manifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return &manifest{NextFile: 1}, nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) < 4 || crc(b[:len(b)-4]) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, fmt.Errorf("%w: manifest checksum mismatch", ErrCorrupt)
	}
	m := &manifest{}
	if err := json.Unmarshal(b[:len(b)-4], m); err != nil {
		return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	return m, nil
}

// removeOrphans deletes files left by a crash between writing a table and
// recording it, before their numbers can be reused.
func (db *DB) removeOrphans(m *manifest) error {
	live := map[string]bool{manifestName: true}
	for _, l := range m.Levels {
		for _, f := range l {
			live[filepath.Base(db.tableName(f.Num))] = true
		}
	}
	names, err := db.fs.List(db.dir)
	if err != nil {
		return err
	}
	for _, n := range names {
		if !live[n] && (strings.HasSuffix(n, ".sst") || strings.HasSuffix(n, ".tmp")) {
			if err := db.fs.Remove(filepath.Join(db.dir, n)); err != nil {
				return err
			}
		}
	}
	return nil
}
