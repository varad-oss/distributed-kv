package lsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
)

// ErrCorrupt reports data that fails its checksum or cannot be decoded.
var ErrCorrupt = errors.New("lsm: corrupt data")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const restartInterval = 16

// A block is a run of prefix-compressed entries:
//
//	shared uvarint | unshared uvarint | valueLen uvarint | keySuffix | value
//
// followed by the offsets of entries that store their full key (restart
// points, one every restartInterval entries) and the number of those offsets.
type blockWriter struct {
	buf      []byte
	restarts []uint32
	last     []byte
	n        int
}

func (w *blockWriter) add(key, val []byte) {
	shared := 0
	if w.n%restartInterval == 0 {
		w.restarts = append(w.restarts, uint32(len(w.buf)))
	} else {
		for shared < len(key) && shared < len(w.last) && key[shared] == w.last[shared] {
			shared++
		}
	}
	w.buf = binary.AppendUvarint(w.buf, uint64(shared))
	w.buf = binary.AppendUvarint(w.buf, uint64(len(key)-shared))
	w.buf = binary.AppendUvarint(w.buf, uint64(len(val)))
	w.buf = append(w.buf, key[shared:]...)
	w.buf = append(w.buf, val...)
	w.last = append(w.last[:0], key...)
	w.n++
}

func (w *blockWriter) size() int { return len(w.buf) + 4*len(w.restarts) + 4 }

// finish returns the encoded block with its checksum and resets the writer.
func (w *blockWriter) finish() []byte {
	for _, r := range w.restarts {
		w.buf = binary.LittleEndian.AppendUint32(w.buf, r)
	}
	w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(w.restarts)))
	out := binary.LittleEndian.AppendUint32(w.buf, crc32.Checksum(w.buf, crcTable))
	*w = blockWriter{last: w.last[:0]}
	return out
}

// checkBlock verifies and strips the checksum.
func checkBlock(b []byte) ([]byte, error) {
	if len(b) < 8 {
		return nil, fmt.Errorf("%w: block of %d bytes", ErrCorrupt, len(b))
	}
	body := b[:len(b)-4]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, fmt.Errorf("%w: block checksum mismatch", ErrCorrupt)
	}
	return body, nil
}

type blockIter struct {
	data     []byte // entries only
	restarts []byte
	nr       int
	next     int // offset of the entry after the current one
	key, val []byte
	valid    bool
	err      error
}

func newBlockIter(block []byte) *blockIter {
	it := &blockIter{}
	if len(block) >= 4 {
		it.nr = int(binary.LittleEndian.Uint32(block[len(block)-4:]))
	}
	end := len(block) - 4 - 4*it.nr
	if it.nr <= 0 || end < 0 {
		it.err = fmt.Errorf("%w: bad restart array", ErrCorrupt)
		return it
	}
	it.data, it.restarts = block[:end], block[end:len(block)-4]
	return it
}

func (it *blockIter) decode(off int) (shared, unshared, vlen, body int, ok bool) {
	p := it.data[off:]
	var v [3]uint64
	for i := range v {
		x, n := binary.Uvarint(p)
		if n <= 0 || x > uint64(len(it.data)) {
			return 0, 0, 0, 0, false
		}
		v[i], p = x, p[n:]
	}
	body = len(it.data) - len(p)
	if v[1]+v[2] > uint64(len(p)) {
		return 0, 0, 0, 0, false
	}
	return int(v[0]), int(v[1]), int(v[2]), body, true
}

func (it *blockIter) Next() {
	it.valid = false
	if it.err != nil || it.next >= len(it.data) {
		return
	}
	shared, unshared, vlen, body, ok := it.decode(it.next)
	if !ok || shared > len(it.key) || shared+unshared < trailerLen {
		it.err = fmt.Errorf("%w: bad block entry", ErrCorrupt)
		return
	}
	it.key = append(it.key[:shared], it.data[body:body+unshared]...)
	it.val = it.data[body+unshared : body+unshared+vlen : body+unshared+vlen]
	it.next = body + unshared + vlen
	it.valid = true
}

func (it *blockIter) seekRestart(i int) {
	it.key, it.valid = it.key[:0], false
	it.next = int(binary.LittleEndian.Uint32(it.restarts[4*i:]))
	if it.next > len(it.data) {
		it.err = fmt.Errorf("%w: restart out of range", ErrCorrupt)
	}
}

func (it *blockIter) First() {
	if it.err == nil {
		it.seekRestart(0)
		it.Next()
	}
}

func (it *blockIter) SeekGE(k []byte) {
	if it.err != nil {
		return
	}
	// Last restart whose key is < k.
	i := sort.Search(it.nr, func(i int) bool {
		off := int(binary.LittleEndian.Uint32(it.restarts[4*i:]))
		if off >= len(it.data) {
			return true
		}
		_, unshared, _, body, ok := it.decode(off)
		return !ok || unshared < trailerLen || compareIKeys(it.data[body:body+unshared], k) >= 0
	})
	it.seekRestart(max(0, i-1))
	for it.Next(); it.valid && compareIKeys(it.key, k) < 0; it.Next() {
	}
}

func (it *blockIter) Valid() bool   { return it.valid }
func (it *blockIter) Key() []byte   { return it.key }
func (it *blockIter) Value() []byte { return it.val }
func (it *blockIter) Err() error    { return it.err }
