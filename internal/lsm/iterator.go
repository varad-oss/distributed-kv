package lsm

import "container/heap"

// iterator walks internal keys in order. Key and Value are valid until the
// next positioning call. After an error Valid is false and Err is non-nil.
type iterator interface {
	First()
	SeekGE(ikey []byte)
	Next()
	Valid() bool
	Key() []byte
	Value() []byte
	Err() error
}

// mergeIter merges sorted iterators into one sorted stream.
type mergeIter struct {
	all  []iterator
	heap iterHeap
	err  error
}

type iterHeap []iterator

func (h iterHeap) Len() int           { return len(h) }
func (h iterHeap) Less(i, j int) bool { return compareIKeys(h[i].Key(), h[j].Key()) < 0 }
func (h iterHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *iterHeap) Push(x any)        { *h = append(*h, x.(iterator)) }
func (h *iterHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func newMergeIter(its ...iterator) *mergeIter { return &mergeIter{all: its} }

func (m *mergeIter) rebuild() {
	m.heap = m.heap[:0]
	for _, it := range m.all {
		if it.Valid() {
			m.heap = append(m.heap, it)
		} else if err := it.Err(); err != nil {
			m.err = err
		}
	}
	heap.Init(&m.heap)
}

func (m *mergeIter) First() {
	for _, it := range m.all {
		it.First()
	}
	m.rebuild()
}

func (m *mergeIter) SeekGE(k []byte) {
	for _, it := range m.all {
		it.SeekGE(k)
	}
	m.rebuild()
}

func (m *mergeIter) Next() {
	top := m.heap[0]
	top.Next()
	if top.Valid() {
		heap.Fix(&m.heap, 0)
		return
	}
	if err := top.Err(); err != nil {
		m.err = err
	}
	heap.Pop(&m.heap)
}

func (m *mergeIter) Valid() bool   { return m.err == nil && len(m.heap) > 0 }
func (m *mergeIter) Key() []byte   { return m.heap[0].Key() }
func (m *mergeIter) Value() []byte { return m.heap[0].Value() }
func (m *mergeIter) Err() error    { return m.err }

// levelIter concatenates the non-overlapping tables of one level, opening a
// block of at most one table at a time.
type levelIter struct {
	files []*fileMeta
	idx   int
	cur   *tableIter
	err   error
}

func (l *levelIter) open(i int) {
	l.idx, l.cur = i, nil
	if i < len(l.files) {
		l.cur = l.files[i].table.iter()
	}
}

func (l *levelIter) First() {
	if l.open(0); l.cur != nil {
		l.cur.First()
	}
	l.skip()
}

func (l *levelIter) SeekGE(k []byte) {
	i := searchFiles(l.files, k)
	if l.open(i); l.cur != nil {
		l.cur.SeekGE(k)
	}
	l.skip()
}

func (l *levelIter) Next() { l.cur.Next(); l.skip() }

func (l *levelIter) skip() {
	for l.cur != nil && !l.cur.Valid() {
		if err := l.cur.Err(); err != nil {
			l.err, l.cur = err, nil
			return
		}
		if l.open(l.idx + 1); l.cur != nil {
			l.cur.First()
		}
	}
}

func (l *levelIter) Valid() bool   { return l.err == nil && l.cur != nil }
func (l *levelIter) Key() []byte   { return l.cur.Key() }
func (l *levelIter) Value() []byte { return l.cur.Value() }
func (l *levelIter) Err() error    { return l.err }
