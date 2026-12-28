// Package kv is the replicated state machine: it turns committed log entries
// into LSM batches. Apply is deterministic, so replicas that apply the same
// log hold the same state.
package kv

import (
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
)

// Op is a command type.
type Op uint8

const (
	OpPut Op = iota + 1
	OpDelete
	OpRegister // open a client session; its ID is the entry's log index
)

// Limits on user input, enforced before proposing.
const (
	MaxKeySize   = 4 << 10
	MaxValueSize = 4 << 20
)

// Command is what clients replicate.
//
// Session and Seq, if set, make retries safe: a session's command with a
// sequence number that was already applied returns the stored result instead
// of running again (Raft thesis §6.3).
type Command struct {
	Op      Op
	Session uint64
	Seq     uint64
	// If Cond is set, the command only takes effect when the key's current
	// version equals CondVersion, with 0 meaning the key does not exist.
	Cond        bool
	CondVersion uint64
	Key, Value  []byte
}

// Code is the outcome of a command that was applied.
type Code uint8

const (
	OK Code = iota
	ConditionFailed
	SessionExpired // unknown session, probably evicted; the command did not run
	StaleSeq       // a later command of the session was already applied
)

// Result is a command's outcome. Version is the log index of the write or, for
// ConditionFailed, the key's current version.
type Result struct {
	Code    Code
	Version uint64
}

// Encode serialises a command.
func (c *Command) Encode() []byte {
	b := make([]byte, 0, len(c.Key)+len(c.Value)+32)
	flags := byte(0)
	if c.Cond {
		flags = 1
	}
	b = append(b, byte(c.Op), flags)
	b = binary.AppendUvarint(b, c.Session)
	b = binary.AppendUvarint(b, c.Seq)
	b = binary.AppendUvarint(b, c.CondVersion)
	b = binary.AppendUvarint(b, uint64(len(c.Key)))
	b = append(b, c.Key...)
	return append(b, c.Value...)
}

// Decode parses a command. Key and Value alias b.
func Decode(b []byte) (Command, error) {
	if len(b) < 2 || b[0] < byte(OpPut) || b[0] > byte(OpRegister) || b[1] > 1 {
		return Command{}, errors.New("kv: malformed command")
	}
	c := Command{Op: Op(b[0]), Cond: b[1] == 1}
	d := raft.Decoder{B: b[2:]}
	c.Session, c.Seq, c.CondVersion, c.Key = d.Uvarint(), d.Uvarint(), d.Uvarint(), d.Bytes()
	c.Value = d.B
	if d.Err != nil {
		return Command{}, fmt.Errorf("kv: malformed command: %w", d.Err)
	}
	return c, nil
}

// User keys and session records share the LSM tree under different prefixes,
// so both are covered by the same atomic batches, flushes and snapshots.
const (
	dataPrefix    = 'd'
	sessionPrefix = 's'
	membersKey    = "m" // the latest committed raft.Membership
)

func dataKey(k []byte) []byte { return append(append(make([]byte, 0, len(k)+1), dataPrefix), k...) }

func sessionKey(id uint64) []byte { return binary.BigEndian.AppendUint64([]byte{sessionPrefix}, id) }

type session struct {
	id     uint64
	seq    uint64
	last   Result
	active uint64 // log index of the latest command; decides eviction order
}

func (s *session) encode() []byte {
	b := binary.AppendUvarint(nil, s.seq)
	b = binary.AppendUvarint(b, uint64(s.last.Code))
	b = binary.AppendUvarint(b, s.last.Version)
	return binary.AppendUvarint(b, s.active)
}

// Machine applies committed entries to a DB.
type Machine struct {
	db          *lsm.DB
	maxSessions int
	sessions    map[uint64]*list.Element
	lru         *list.List // of *session, least recently active first
	batch       lsm.Batch
}

// New returns a Machine over db. maxSessions must be the same on every replica
// because it decides which sessions are evicted.
func New(db *lsm.DB, maxSessions int) (*Machine, error) {
	m := &Machine{db: db, maxSessions: maxSessions}
	return m, m.Reload()
}

// Reload rebuilds in-memory state from the DB after it was opened or replaced.
func (m *Machine) Reload() error {
	m.sessions, m.lru = map[uint64]*list.Element{}, list.New()
	snap := m.db.Snapshot()
	defer snap.Close()
	var all []*session
	it := snap.Iter([]byte{sessionPrefix}, []byte{sessionPrefix + 1})
	for ; it.Valid(); it.Next() {
		d := raft.Decoder{B: it.Value()}
		s := &session{id: binary.BigEndian.Uint64(it.Key()[1:]), seq: d.Uvarint()}
		s.last = Result{Code: Code(d.Uvarint()), Version: d.Uvarint()}
		s.active = d.Uvarint()
		if d.Err != nil {
			return fmt.Errorf("kv: session %d: %w", s.id, d.Err)
		}
		all = append(all, s)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].active < all[j].active })
	for _, s := range all {
		m.sessions[s.id] = m.lru.PushBack(s)
	}
	return it.Err()
}

// Apply executes one committed entry. An error means the replica's storage has
// failed and it must stop; client mistakes are reported in Result.
func (m *Machine) Apply(e raft.Entry) (Result, error) {
	m.batch.Reset()
	res := Result{}
	if raft.IsConf(e.Data) {
		m.batch.Put([]byte(membersKey), e.Data)
		res.Version = e.Index
	} else if len(e.Data) > 0 {
		c, err := Decode(e.Data)
		if err != nil {
			return res, err // proposers validate, so this is corruption
		}
		if res, err = m.run(c, e.Index); err != nil {
			return res, err
		}
	}
	return res, m.db.Apply(&m.batch, lsm.Position{Index: e.Index, Term: e.Term})
}

func (m *Machine) run(c Command, index uint64) (Result, error) {
	if c.Op == OpRegister {
		s := &session{id: index, active: index, last: Result{Version: index}}
		m.sessions[index] = m.lru.PushBack(s)
		m.batch.Put(sessionKey(index), s.encode())
		if len(m.sessions) > m.maxSessions {
			old := m.lru.Remove(m.lru.Front()).(*session)
			delete(m.sessions, old.id)
			m.batch.Delete(sessionKey(old.id))
		}
		return s.last, nil
	}
	var el *list.Element
	if c.Session != 0 {
		if el = m.sessions[c.Session]; el == nil {
			return Result{Code: SessionExpired}, nil
		}
		s := el.Value.(*session)
		if c.Seq == s.seq {
			return s.last, nil
		}
		if c.Seq < s.seq {
			return Result{Code: StaleSeq}, nil
		}
	}
	res, err := m.execute(c, index)
	if err == nil && el != nil {
		s := el.Value.(*session)
		s.seq, s.last, s.active = c.Seq, res, index
		m.lru.MoveToBack(el)
		m.batch.Put(sessionKey(s.id), s.encode())
	}
	return res, err
}

func (m *Machine) execute(c Command, index uint64) (Result, error) {
	key := dataKey(c.Key)
	if c.Cond {
		_, ver, ok, err := m.db.Get(key)
		if err != nil {
			return Result{}, err
		}
		if !ok {
			ver = 0
		}
		if ver != c.CondVersion {
			return Result{Code: ConditionFailed, Version: ver}, nil
		}
	}
	if c.Op == OpDelete {
		m.batch.Delete(key)
	} else {
		m.batch.Put(key, c.Value)
	}
	return Result{Version: index}, nil
}

// Members returns the last membership applied to db, or nil if it never changed.
func Members(db *lsm.DB) (*raft.Membership, error) {
	b, index, ok, err := db.Get([]byte(membersKey))
	if err != nil || !ok {
		return nil, err
	}
	return raft.DecodeMembership(b, index)
}

// Item is a key with its value and version.
type Item struct {
	Key, Value []byte
	Version    uint64
}

// Get reads one key from a snapshot.
func Get(s *lsm.Snapshot, key []byte) (Item, bool, error) {
	v, ver, ok, err := s.Get(dataKey(key))
	return Item{Key: key, Value: v, Version: ver}, ok, err
}

// Scan returns up to limit items with the given prefix, starting after the key
// `after` if it is non-nil, and whether more remain.
func Scan(s *lsm.Snapshot, prefix, after []byte, limit int) (items []Item, more bool, err error) {
	lower := dataKey(prefix)
	upper := append([]byte(nil), lower...)
	for i := len(upper) - 1; ; i-- { // prefix successor; 'd' never overflows
		if upper[i]++; upper[i] != 0 {
			upper = upper[:i+1]
			break
		}
	}
	if after != nil {
		if a := append(dataKey(after), 0); string(a) > string(lower) {
			lower = a
		}
	}
	it := s.Iter(lower, upper)
	for ; it.Valid(); it.Next() {
		if len(items) == limit {
			return items, true, nil
		}
		items = append(items, Item{Key: append([]byte(nil), it.Key()[1:]...), Value: append([]byte(nil), it.Value()...), Version: it.Version()})
	}
	return items, false, it.Err()
}
