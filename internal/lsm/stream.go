package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
)

// Snapshot stream format, used to bring a far-behind replica up to date:
//
//	magic | index u64 | term u64 | record* | end marker | crc32c of all before
//
// A record is keyLen+1 uvarint, valueLen uvarint, version uvarint, key, value;
// a zero keyLen field marks the end.
const streamMagic = "dkvsnap1"

const maxStreamField = 64 << 20 // sanity bound when decoding untrusted lengths

// WriteTo streams every live key in the snapshot.
func (s *Snapshot) WriteTo(w io.Writer) (int64, error) {
	sum := crc32.New(crcTable)
	cw := &countWriter{w: w}
	bw := bufio.NewWriterSize(io.MultiWriter(cw, sum), 64<<10)
	hdr := binary.LittleEndian.AppendUint64([]byte(streamMagic), s.Pos.Index)
	bw.Write(binary.LittleEndian.AppendUint64(hdr, s.Pos.Term)) // errors are sticky in bufio
	var buf []byte
	it := s.Iter(nil, nil)
	for ; it.Valid(); it.Next() {
		buf = binary.AppendUvarint(buf[:0], uint64(len(it.Key()))+1)
		buf = binary.AppendUvarint(buf, uint64(len(it.Value())))
		buf = binary.AppendUvarint(buf, it.Version())
		buf = append(buf, it.Key()...)
		bw.Write(buf)
		if _, err := bw.Write(it.Value()); err != nil {
			return cw.n, err
		}
	}
	if err := it.Err(); err != nil {
		return cw.n, err
	}
	bw.WriteByte(0)
	if err := bw.Flush(); err != nil {
		return cw.n, err
	}
	_, err := cw.Write(binary.LittleEndian.AppendUint32(nil, sum.Sum32()))
	return cw.n, err
}

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// Ingest is a received snapshot, staged on disk but not yet visible.
type Ingest struct {
	db  *DB
	out *output
	Pos Position
}

type sumReader struct {
	r   *bufio.Reader
	sum hash.Hash32
}

func (s *sumReader) ReadByte() (byte, error) {
	b, err := s.r.ReadByte()
	if err == nil {
		s.sum.Write([]byte{b})
	}
	return b, err
}

func (s *sumReader) full(n uint64) ([]byte, error) {
	if n > maxStreamField {
		return nil, fmt.Errorf("%w: field of %d bytes in snapshot stream", ErrCorrupt, n)
	}
	b := make([]byte, n)
	_, err := io.ReadFull(s.r, b)
	s.sum.Write(b)
	return b, err
}

// Stage reads a snapshot stream into new tables. It is safe to call while the
// DB is in use. The caller must finish with Commit or Abort.
func (db *DB) Stage(r io.Reader) (*Ingest, error) {
	in := &Ingest{db: db, out: &output{db: db, limit: uint64(db.opts.TableSize)}}
	if err := in.read(&sumReader{bufio.NewReaderSize(r, 64<<10), crc32.New(crcTable)}); err != nil {
		in.out.discard()
		return nil, err
	}
	return in, nil
}

func (in *Ingest) read(r *sumReader) error {
	hdr, err := r.full(uint64(len(streamMagic)) + 16)
	if err != nil {
		return err
	}
	if string(hdr[:len(streamMagic)]) != streamMagic {
		return fmt.Errorf("%w: not a snapshot stream", ErrCorrupt)
	}
	in.Pos.Index = binary.LittleEndian.Uint64(hdr[8:])
	in.Pos.Term = binary.LittleEndian.Uint64(hdr[16:])
	var last []byte
	for n := 0; ; n++ {
		klen, err := binary.ReadUvarint(r)
		if err != nil {
			return err
		}
		if klen == 0 {
			break
		}
		vlen, err := binary.ReadUvarint(r)
		if err != nil {
			return err
		}
		seq, err := binary.ReadUvarint(r)
		if err != nil {
			return err
		}
		key, err := r.full(klen - 1)
		if err != nil {
			return err
		}
		val, err := r.full(vlen)
		if err != nil {
			return err
		}
		if seq > in.Pos.Index || (n > 0 && bytes.Compare(last, key) >= 0) {
			return fmt.Errorf("%w: snapshot stream out of order", ErrCorrupt)
		}
		last = key
		if err := in.out.add(appendIKey(nil, key, seq, kindSet), val); err != nil {
			return err
		}
	}
	want := r.sum.Sum32()
	var tail [4]byte
	if _, err := io.ReadFull(r.r, tail[:]); err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(tail[:]) != want {
		return fmt.Errorf("%w: snapshot stream checksum mismatch", ErrCorrupt)
	}
	return in.out.finish()
}

// Commit atomically replaces the entire contents of the DB with the staged
// snapshot. It must not run concurrently with Apply.
func (in *Ingest) Commit() error {
	db := in.db
	db.mu.Lock()
	if in.Pos.Index <= db.applied.Index {
		applied := db.applied.Index
		db.mu.Unlock()
		in.Abort()
		return fmt.Errorf("lsm: ingest at %d after %d", in.Pos.Index, applied)
	}
	db.mu.Unlock()
	_, err := db.install(func(m *manifest) bool {
		m.Levels = [numLevels][]*fileMeta{numLevels - 1: in.out.files}
		m.Applied = in.Pos
		return true
	}, func() {
		// Void in-flight flushes and compactions. This must happen in the same
		// critical section that drops their inputs: bumped any earlier, a flush
		// could start on an old memtable, record the new epoch, and later
		// publish stale data over the snapshot.
		db.epoch++
		db.mem, db.imm = newMemtable(), nil
		db.mem.applied, db.applied = in.Pos, in.Pos
		db.cursor = [numLevels][]byte{}
	})
	if err != nil {
		db.fail(err)
	}
	return err
}

// Abort discards the staged tables.
func (in *Ingest) Abort() { in.out.discard() }
