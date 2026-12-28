package kv

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

type harness struct {
	t   *testing.T
	fs  *vfs.MemFS
	db  *lsm.DB
	m   *Machine
	idx uint64
}

func newHarness(t *testing.T, maxSessions int) *harness {
	h := &harness{t: t, fs: vfs.NewMemFS()}
	var err error
	if h.db, err = lsm.Open(h.fs, "db", lsm.Options{Inline: true}); err == nil {
		h.m, err = New(h.db, maxSessions)
	}
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *harness) apply(c Command) Result {
	h.t.Helper()
	h.idx++
	r, err := h.m.Apply(raft.Entry{Index: h.idx, Term: 1, Data: c.Encode()})
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

func put(k, v string) Command { return Command{Op: OpPut, Key: []byte(k), Value: []byte(v)} }

func TestConditions(t *testing.T) {
	h := newHarness(t, 10)
	create := put("k", "1")
	create.Cond = true
	v1 := h.apply(create)
	if v1.Code != OK {
		t.Fatal("create failed")
	}
	if r := h.apply(create); r.Code != ConditionFailed || r.Version != v1.Version {
		t.Fatalf("second create: %+v", r)
	}
	upd := put("k", "2")
	upd.Cond, upd.CondVersion = true, v1.Version
	if r := h.apply(upd); r.Code != OK {
		t.Fatalf("update: %+v", r)
	}
	del := Command{Op: OpDelete, Key: []byte("k"), Cond: true, CondVersion: v1.Version}
	if r := h.apply(del); r.Code != ConditionFailed {
		t.Fatalf("delete at an old version: %+v", r)
	}
}

func TestSessionsDeduplicate(t *testing.T) {
	h := newHarness(t, 2)
	s := h.apply(Command{Op: OpRegister}).Version
	c := put("k", "1")
	c.Cond, c.Session, c.Seq = true, s, 1
	first := h.apply(c)
	if again := h.apply(c); again != first || first.Code != OK {
		t.Fatalf("retry returned %+v, first %+v", again, first)
	}
	// The table survives a flush and reload.
	if err := h.db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := h.m.Reload(); err != nil {
		t.Fatal(err)
	}
	if again := h.apply(c); again != first {
		t.Fatalf("after reload: %+v", again)
	}
	c.Seq = 2
	h.apply(c)
	c.Seq = 1
	if r := h.apply(c); r.Code != StaleSeq {
		t.Fatalf("old sequence number: %+v", r)
	}
	// The least recently used session is evicted.
	s2 := h.apply(Command{Op: OpRegister}).Version
	c.Seq = 3
	h.apply(c) // s is now more recent than s2
	h.apply(Command{Op: OpRegister})
	c.Session, c.Seq = s2, 1
	if r := h.apply(c); r.Code != SessionExpired {
		t.Fatalf("evicted session: %+v", r)
	}
	c.Session, c.Seq = s, 4
	if r := h.apply(c); r.Code == SessionExpired {
		t.Fatal("active session was evicted")
	}
}

func TestScan(t *testing.T) {
	h := newHarness(t, 10)
	h.apply(Command{Op: OpRegister}) // must not show up in scans
	for i := range 25 {
		h.apply(put(fmt.Sprintf("a/%02d", i), "x"))
	}
	h.apply(put("b", "x"))
	h.apply(put("\xff", "x"))
	s := h.db.Snapshot()
	defer s.Close()
	var got []string
	var after []byte
	for more := true; more; {
		items, m, err := Scan(s, []byte("a/"), after, 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range items {
			got = append(got, string(it.Key))
			after = it.Key
		}
		more = m
	}
	if len(got) != 25 || got[0] != "a/00" || got[24] != "a/24" {
		t.Fatalf("scan: %v", got)
	}
	if items, _, _ := Scan(s, nil, nil, 100); len(items) != 27 {
		t.Fatalf("full scan returned %d items", len(items))
	}
	if items, _, _ := Scan(s, []byte("\xff"), nil, 100); len(items) != 1 {
		t.Fatalf("0xff prefix returned %d items", len(items))
	}
}

func FuzzDecode(f *testing.F) {
	f.Add((&Command{Op: OpPut, Session: 1, Seq: 2, Cond: true, CondVersion: 3, Key: []byte("k"), Value: []byte("v")}).Encode())
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := Decode(b)
		if err != nil {
			return
		}
		c2, err := Decode(c.Encode())
		if err != nil || !bytes.Equal(c.Key, c2.Key) || !bytes.Equal(c.Value, c2.Value) {
			t.Fatalf("round trip: %+v %+v %v", c, c2, err)
		}
		c.Key, c.Value, c2.Key, c2.Value = nil, nil, nil, nil
		if !reflect.DeepEqual(c, c2) {
			t.Fatalf("round trip: %+v %+v", c, c2)
		}
	})
}
