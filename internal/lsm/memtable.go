package lsm

import (
	"bytes"
	"math/rand/v2"
	"sync/atomic"
)

const maxHeight = 14

// memtable is a skiplist safe for one writer and any number of concurrent
// readers without locks. A node is fully built before it is linked with an
// atomic store, bottom level first, and nodes are never modified or removed.
type memtable struct {
	head    node
	height  atomic.Int32
	size    atomic.Int64
	count   int
	rng     *rand.Rand
	applied Position // last batch this table contains; owned by DB.mu
}

type node struct {
	key, val []byte
	next     []atomic.Pointer[node]
}

const nodeOverhead = 96 // rough per-node bookkeeping cost, for flush sizing

func newMemtable() *memtable {
	m := &memtable{rng: rand.New(rand.NewPCG(0x9e3779b97f4a7c15, 1))}
	m.head.next = make([]atomic.Pointer[node], maxHeight)
	m.height.Store(1)
	return m
}

// add inserts an internal key. The key must not already be present, which
// holds because every batch carries a new sequence number.
func (m *memtable) add(key, val []byte) {
	h := 1
	for h < maxHeight && m.rng.Uint32()&3 == 0 {
		h++
	}
	n := &node{key: key, val: val, next: make([]atomic.Pointer[node], h)}
	if int32(h) > m.height.Load() {
		m.height.Store(int32(h)) // readers seeing the new height find nil links
	}
	var prev [maxHeight]*node
	m.findGE(key, &prev)
	for i := 0; i < h; i++ {
		n.next[i].Store(prev[i].next[i].Load())
	}
	for i := 0; i < h; i++ {
		prev[i].next[i].Store(n)
	}
	m.count++
	m.size.Add(int64(len(key) + len(val) + nodeOverhead))
}

func (m *memtable) findGE(key []byte, prev *[maxHeight]*node) *node {
	x := &m.head
	for i := int(m.height.Load()) - 1; ; i-- {
		nx := x.next[i].Load()
		for nx != nil && compareIKeys(nx.key, key) < 0 {
			x, nx = nx, nx.next[i].Load()
		}
		if prev != nil {
			prev[i] = x
		}
		if i == 0 {
			return nx
		}
	}
}

func (m *memtable) get(user []byte, seek []byte) (lookup, bool) {
	n := m.findGE(seek, nil)
	if n == nil || !bytes.Equal(userKey(n.key), user) {
		return lookup{}, false
	}
	return lookup{value: n.val, seq: seqOf(n.key), kind: kindOf(n.key)}, true
}

type memIter struct {
	m *memtable
	n *node
}

func (m *memtable) iter() *memIter { return &memIter{m: m} }

func (it *memIter) First()          { it.n = it.m.head.next[0].Load() }
func (it *memIter) SeekGE(k []byte) { it.n = it.m.findGE(k, nil) }
func (it *memIter) Next()           { it.n = it.n.next[0].Load() }
func (it *memIter) Valid() bool     { return it.n != nil }
func (it *memIter) Key() []byte     { return it.n.key }
func (it *memIter) Value() []byte   { return it.n.val }
func (it *memIter) Err() error      { return nil }
