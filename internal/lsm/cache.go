package lsm

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// blockCache is a sharded LRU over verified blocks, bounded by bytes.
type blockCache struct {
	shards       [16]cacheShard
	hits, misses atomic.Uint64
}

type cacheKey struct {
	file uint64
	off  uint64
}

type cacheEntry struct {
	key   cacheKey
	block []byte
}

type cacheShard struct {
	mu    sync.Mutex
	cap   int
	bytes int
	lru   list.List
	m     map[cacheKey]*list.Element
}

func newBlockCache(capacity int) *blockCache {
	c := &blockCache{}
	for i := range c.shards {
		c.shards[i].cap = capacity / len(c.shards)
		c.shards[i].m = map[cacheKey]*list.Element{}
	}
	return c
}

func (c *blockCache) shard(k cacheKey) *cacheShard {
	return &c.shards[mix(k.file<<40^k.off)%uint64(len(c.shards))]
}

func (c *blockCache) get(k cacheKey) ([]byte, bool) {
	s := c.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.m[k]; ok {
		s.lru.MoveToFront(e)
		c.hits.Add(1)
		return e.Value.(*cacheEntry).block, true
	}
	c.misses.Add(1)
	return nil, false
}

func (c *blockCache) put(k cacheKey, block []byte) {
	s := c.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[k]; ok || len(block) > s.cap {
		return
	}
	s.m[k] = s.lru.PushFront(&cacheEntry{k, block})
	s.bytes += len(block)
	for s.bytes > s.cap {
		e := s.lru.Back()
		ent := s.lru.Remove(e).(*cacheEntry)
		delete(s.m, ent.key)
		s.bytes -= len(ent.block)
	}
}
