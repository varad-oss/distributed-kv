package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/varad-oss/distributed-kv/internal/vfs"
)

// Table file layout:
//
//	data block* | bloom filter | index block | footer
//
// Every section carries a CRC32C. The index maps the last internal key of each
// data block to its offset and length. The footer is fixed size:
//
//	filterOff u64 | filterLen u32 | indexOff u64 | indexLen u32 | crc u32 | magic u32
const (
	footerLen  = 32
	tableMagic = 0x64_6b_76_31 // "dkv1"
)

func crc(b []byte) uint32 { return crc32.Checksum(b, crcTable) }

type tableWriter struct {
	f        vfs.File
	opts     *Options
	buf      []byte // finished blocks not yet written to f
	off      uint64
	data     blockWriter
	index    blockWriter
	hashes   []uint64
	lastUser []byte
	smallest []byte
	largest  []byte
	entries  uint64
}

func newTableWriter(f vfs.File, opts *Options) *tableWriter { return &tableWriter{f: f, opts: opts} }

func (w *tableWriter) add(ik, val []byte) error {
	if w.entries == 0 {
		w.smallest = bytes.Clone(ik)
	}
	if u := userKey(ik); w.entries == 0 || !bytes.Equal(u, w.lastUser) {
		w.hashes = append(w.hashes, hashKey(u))
		w.lastUser = append(w.lastUser[:0], u...)
	}
	w.data.add(ik, val)
	w.entries++
	w.largest = append(w.largest[:0], ik...)
	if w.data.size() >= w.opts.BlockSize {
		return w.finishBlock()
	}
	return nil
}

func (w *tableWriter) size() uint64 { return w.off + uint64(w.data.size()) }

func (w *tableWriter) emit(b []byte) (handle []byte, err error) {
	handle = binary.AppendUvarint(nil, w.off)
	handle = binary.AppendUvarint(handle, uint64(len(b)))
	w.buf = append(w.buf, b...)
	w.off += uint64(len(b))
	if len(w.buf) >= 256<<10 {
		err = w.flushBuf()
	}
	return handle, err
}

func (w *tableWriter) flushBuf() error {
	_, err := w.f.Write(w.buf)
	w.buf = w.buf[:0]
	return err
}

func (w *tableWriter) finishBlock() error {
	if w.data.n == 0 {
		return nil
	}
	h, err := w.emit(w.data.finish())
	w.index.add(w.largest, h)
	return err
}

// finish writes the trailing sections and syncs the file. The caller must sync
// the directory before referencing the table from a manifest.
func (w *tableWriter) finish() error {
	if err := w.finishBlock(); err != nil {
		return err
	}
	var foot []byte
	filter := buildBloom(w.hashes, w.opts.BloomBitsPerKey)
	filter = binary.LittleEndian.AppendUint32(filter, crc(filter))
	index := w.index.finish()
	foot = binary.LittleEndian.AppendUint64(foot, w.off)
	foot = binary.LittleEndian.AppendUint32(foot, uint32(len(filter)))
	foot = binary.LittleEndian.AppendUint64(foot, w.off+uint64(len(filter)))
	foot = binary.LittleEndian.AppendUint32(foot, uint32(len(index)))
	foot = binary.LittleEndian.AppendUint32(foot, crc(foot))
	foot = binary.LittleEndian.AppendUint32(foot, tableMagic)
	w.buf = append(append(append(w.buf, filter...), index...), foot...)
	w.off += uint64(len(filter) + len(index) + len(foot))
	if err := w.flushBuf(); err != nil {
		return err
	}
	return w.f.Sync()
}

// table is an open, immutable table. The index and filter stay in memory.
type table struct {
	f      vfs.File
	num    uint64
	cache  *blockCache
	index  []byte
	filter []byte
}

func readSection(f vfs.File, off uint64, n uint32, size int64) ([]byte, error) {
	if off+uint64(n) > uint64(size) || n < 4 {
		return nil, fmt.Errorf("%w: section out of range", ErrCorrupt)
	}
	b := make([]byte, n)
	if _, err := f.ReadAt(b, int64(off)); err != nil && err != io.EOF {
		return nil, err
	}
	body := b[:n-4]
	if crc(body) != binary.LittleEndian.Uint32(b[n-4:]) {
		return nil, fmt.Errorf("%w: section checksum mismatch", ErrCorrupt)
	}
	return body, nil
}

func openTable(fs vfs.FS, name string, num uint64, cache *blockCache) (*table, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	t, err := loadTable(f, num, cache)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("table %s: %w", name, err)
	}
	return t, nil
}

func loadTable(f vfs.File, num uint64, cache *blockCache) (*table, error) {
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < footerLen {
		return nil, fmt.Errorf("%w: %d-byte table", ErrCorrupt, size)
	}
	foot := make([]byte, footerLen)
	if _, err := f.ReadAt(foot, size-footerLen); err != nil && err != io.EOF {
		return nil, err
	}
	le := binary.LittleEndian
	if le.Uint32(foot[28:]) != tableMagic || crc(foot[:24]) != le.Uint32(foot[24:]) {
		return nil, fmt.Errorf("%w: bad footer", ErrCorrupt)
	}
	t := &table{f: f, num: num, cache: cache}
	if t.filter, err = readSection(f, le.Uint64(foot), le.Uint32(foot[8:]), size); err != nil {
		return nil, err
	}
	if t.index, err = readSection(f, le.Uint64(foot[12:]), le.Uint32(foot[20:]), size); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *table) block(handle []byte) ([]byte, error) {
	off, n := binary.Uvarint(handle)
	if n <= 0 {
		return nil, fmt.Errorf("%w: bad block handle", ErrCorrupt)
	}
	length, m := binary.Uvarint(handle[n:])
	if m <= 0 || length > 1<<31 {
		return nil, fmt.Errorf("%w: bad block handle", ErrCorrupt)
	}
	k := cacheKey{t.num, off}
	if b, ok := t.cache.get(k); ok {
		return b, nil
	}
	b := make([]byte, length)
	if _, err := t.f.ReadAt(b, int64(off)); err != nil && err != io.EOF {
		return nil, err
	}
	body, err := checkBlock(b)
	if err != nil {
		return nil, fmt.Errorf("table %d offset %d: %w", t.num, off, err)
	}
	t.cache.put(k, body)
	return body, nil
}

func (t *table) get(user, seek []byte, hash uint64) (lookup, bool, error) {
	if !bloomMayContain(t.filter, hash) {
		return lookup{}, false, nil
	}
	it := t.iter()
	it.SeekGE(seek)
	if !it.Valid() || !bytes.Equal(userKey(it.Key()), user) {
		return lookup{}, false, it.Err()
	}
	return lookup{value: it.Value(), seq: seqOf(it.Key()), kind: kindOf(it.Key())}, true, nil
}

// tableIter is a two-level iterator: index block, then data block.
type tableIter struct {
	t     *table
	index *blockIter
	data  *blockIter
	err   error
}

func (t *table) iter() *tableIter { return &tableIter{t: t, index: newBlockIter(t.index)} }

func (it *tableIter) load() bool {
	it.data = nil
	if !it.index.Valid() {
		it.err = it.index.Err()
		return false
	}
	b, err := it.t.block(it.index.Value())
	if err != nil {
		it.err = err
		return false
	}
	it.data = newBlockIter(b)
	return true
}

func (it *tableIter) settle() {
	for it.data != nil && !it.data.Valid() {
		if it.err = it.data.Err(); it.err != nil {
			return
		}
		it.index.Next()
		if it.load() {
			it.data.First()
		}
	}
}

func (it *tableIter) First() {
	if it.index.First(); it.load() {
		it.data.First()
	}
	it.settle()
}

func (it *tableIter) SeekGE(k []byte) {
	if it.index.SeekGE(k); it.load() {
		it.data.SeekGE(k)
	}
	it.settle()
}

func (it *tableIter) Next()         { it.data.Next(); it.settle() }
func (it *tableIter) Valid() bool   { return it.err == nil && it.data != nil && it.data.Valid() }
func (it *tableIter) Key() []byte   { return it.data.Key() }
func (it *tableIter) Value() []byte { return it.data.Value() }
func (it *tableIter) Err() error    { return it.err }
