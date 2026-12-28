// Package vfs abstracts the small part of a filesystem the storage layers use,
// so the same code runs on a real disk and on MemFS, which models what a power
// failure does to data that was never fsynced.
package vfs

import (
	"io"
	"os"
	"path/filepath"
	"sort"
)

// File is an append-only file with random reads.
type File interface {
	io.Writer
	io.ReaderAt
	io.Closer
	// Sync makes the file's contents (not its directory entry) durable.
	Sync() error
	// Truncate shortens the file; later writes append at the new end.
	Truncate(size int64) error
	Size() (int64, error)
}

// FS is a filesystem. Names created, renamed or removed become durable only
// after SyncDir on the parent directory, as on POSIX.
type FS interface {
	Create(name string) (File, error)
	Open(name string) (File, error)       // read-only
	OpenAppend(name string) (File, error) // existing file, read and append
	Remove(name string) error
	Rename(oldName, newName string) error
	List(dir string) ([]string, error) // base names, sorted
	MkdirAll(dir string) error
	SyncDir(dir string) error
}

// OS is the real filesystem.
type OS struct{}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func wrap(f *os.File, err error) (File, error) {
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (OS) Create(name string) (File, error) {
	return wrap(os.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND, 0o644))
}
func (OS) Open(name string) (File, error) { return wrap(os.Open(name)) }
func (OS) OpenAppend(name string) (File, error) {
	return wrap(os.OpenFile(name, os.O_RDWR|os.O_APPEND, 0o644))
}
func (OS) Remove(name string) error  { return os.Remove(name) }
func (OS) Rename(o, n string) error  { return os.Rename(o, n) }
func (OS) MkdirAll(dir string) error { return os.MkdirAll(dir, 0o755) }
func (OS) List(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(ents))
	for _, e := range ents {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

func (OS) SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// WriteFileAtomic replaces name with data such that a crash at any point
// leaves either the complete old contents or the complete new contents.
func WriteFileAtomic(fs FS, name string, data []byte) error {
	tmp := name + ".tmp"
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fs.Rename(tmp, name); err != nil {
		return err
	}
	return fs.SyncDir(filepath.Dir(name))
}

// ReadFile reads a whole file.
func ReadFile(fs FS, name string) ([]byte, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	n, err := f.Size()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, n)
	if n == 0 {
		return buf, nil
	}
	if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return buf, nil
}
