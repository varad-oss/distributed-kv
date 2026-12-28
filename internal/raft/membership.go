package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// Membership changes one server at a time (Raft thesis §4.1), so the majorities
// of consecutive configurations always overlap. A configuration is an ordinary
// log entry that takes effect on each node as soon as it is appended, and is
// undone if the entry is truncated. New servers join as learners, which receive
// the log but do not vote, and are promoted once they have caught up.

// Member is one server. Addr is opaque to this package.
type Member struct {
	ID      uint64
	Learner bool
	Addr    string
}

// Membership is a configuration. It is immutable once published.
type Membership struct {
	Index   uint64   // log index that introduced it, 0 for the initial one
	Members []Member // sorted by ID
	// Removed lists past members. Their IDs must not be used again: a
	// replacement with an empty disk would have forgotten its votes.
	Removed []uint64
}

// Find returns the member with the given ID, or nil.
func (m *Membership) Find(id uint64) *Member {
	for i := range m.Members {
		if m.Members[i].ID == id {
			return &m.Members[i]
		}
	}
	return nil
}

func (m *Membership) voter(id uint64) bool { x := m.Find(id); return x != nil && !x.Learner }

// Voters returns the IDs of voting members.
func (m *Membership) Voters() []uint64 {
	var ids []uint64
	for _, x := range m.Members {
		if !x.Learner {
			ids = append(ids, x.ID)
		}
	}
	return ids
}

// confMarker is the first byte of entries that hold a Membership. Commands may
// not start with it.
const confMarker = 0xff

// IsConf reports whether an entry's data is a configuration.
func IsConf(data []byte) bool { return len(data) > 0 && data[0] == confMarker }

// Encode serialises everything but Index.
func (m *Membership) Encode() []byte {
	b := binary.AppendUvarint([]byte{confMarker}, uint64(len(m.Members)))
	for _, x := range m.Members {
		b = binary.AppendUvarint(b, x.ID)
		kind := uint64(0)
		if x.Learner {
			kind = 1
		}
		b = binary.AppendUvarint(b, kind)
		b = binary.AppendUvarint(b, uint64(len(x.Addr)))
		b = append(b, x.Addr...)
	}
	b = binary.AppendUvarint(b, uint64(len(m.Removed)))
	for _, id := range m.Removed {
		b = binary.AppendUvarint(b, id)
	}
	return b
}

// DecodeMembership parses the result of Encode.
func DecodeMembership(b []byte, index uint64) (*Membership, error) {
	if !IsConf(b) {
		return nil, ErrDecode
	}
	m := &Membership{Index: index}
	d := &Decoder{B: b[1:]}
	last := uint64(0)
	for n := d.Uvarint(); n > 0 && d.Err == nil; n-- {
		x := Member{ID: d.Uvarint()}
		kind := d.Uvarint()
		x.Learner, x.Addr = kind == 1, string(d.Bytes())
		if d.Err == nil && (x.ID <= last || kind > 1) {
			return nil, fmt.Errorf("%w: bad member", ErrDecode)
		}
		last = x.ID
		m.Members = append(m.Members, x)
	}
	for n := d.Uvarint(); n > 0 && d.Err == nil; n-- {
		m.Removed = append(m.Removed, d.Uvarint())
	}
	if d.Err == nil && len(d.B) != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", ErrDecode)
	}
	return m, d.Err
}

// ChangeOp is a kind of membership change.
type ChangeOp uint8

const (
	AddLearner ChangeOp = iota + 1
	Promote
	Remove
)

// Change is a request to alter the membership.
type Change struct {
	Op     ChangeOp
	Member Member // only ID is used by Promote and Remove
}

// Reasons to refuse a change. None of them leaves anything in the log.
var (
	ErrConfBusy     = errors.New("raft: another membership change is in progress")
	ErrRemoveLeader = errors.New("raft: the leader cannot remove itself; transfer leadership first")
	ErrConfInvalid  = errors.New("raft: invalid membership change")
)

// promoteWindow is how many entries a learner may lag and still be promoted.
const promoteWindow = 500

func (r *Raft) conf() *Membership { return r.confs[len(r.confs)-1] }

// Members returns the configuration in effect, committed or not.
func (r *Raft) Members() *Membership { return r.conf() }

// reconfigure recomputes what depends on the configuration.
func (r *Raft) reconfigure() {
	c := r.conf()
	r.voters, r.order = c.Voters(), nil
	for _, m := range c.Members {
		if m.ID != r.cfg.ID {
			r.order = append(r.order, m.ID)
		}
	}
	if r.role != Leader {
		return
	}
	for _, id := range r.order {
		if r.prs[id] == nil {
			r.prs[id] = &progress{next: r.log.last() + 1, active: true}
		}
	}
	for id := range r.prs {
		if c.Find(id) == nil {
			delete(r.prs, id)
		}
	}
	if !slices.Contains(r.voters, r.transferee) {
		r.transferee = 0
	}
}

// append adds entries to the log, replacing any conflicting tail, and keeps
// the configuration in step with it.
func (r *Raft) append(entries []Entry) {
	changed := false
	for len(r.confs) > 1 && r.conf().Index >= entries[0].Index {
		r.confs, changed = r.confs[:len(r.confs)-1], true
	}
	r.log.truncateAndAppend(entries)
	for _, e := range entries {
		if IsConf(e.Data) {
			m, err := DecodeMembership(e.Data, e.Index)
			if err != nil {
				panic(err) // checked on receipt and on recovery
			}
			r.confs, changed = append(r.confs, m), true
		}
	}
	if changed {
		r.reconfigure()
	}
}

// ProposeChange appends a membership change. Like a command, it is committed
// once an entry with the returned index and term is applied.
func (r *Raft) ProposeChange(ch Change) (index, term uint64, err error) {
	if r.role != Leader || r.transferee != 0 {
		return 0, 0, ErrNotLeader
	}
	cur, id := r.conf(), ch.Member.ID
	// One change at a time, and none before an entry of this term commits: a
	// configuration left over from an earlier term could otherwise be in force
	// elsewhere without overlapping the new one.
	if t, _ := r.log.term(r.log.committed); cur.Index > r.log.committed || t != r.term {
		return 0, 0, ErrConfBusy
	}
	next := &Membership{Members: slices.Clone(cur.Members), Removed: slices.Clone(cur.Removed)}
	at := slices.IndexFunc(next.Members, func(m Member) bool { return m.ID == id })
	switch {
	case ch.Op == AddLearner:
		if id == 0 || at >= 0 {
			return 0, 0, fmt.Errorf("%w: node %d is already a member", ErrConfInvalid, id)
		}
		if slices.Contains(cur.Removed, id) {
			return 0, 0, fmt.Errorf("%w: ID %d belonged to a removed node; use a new one", ErrConfInvalid, id)
		}
		next.Members = append(next.Members, Member{ID: id, Learner: true, Addr: ch.Member.Addr})
		slices.SortFunc(next.Members, func(a, b Member) int {
			if a.ID < b.ID {
				return -1
			}
			return 1
		})
	case at < 0:
		return 0, 0, fmt.Errorf("%w: node %d is not a member", ErrConfInvalid, id)
	case ch.Op == Promote:
		if !next.Members[at].Learner || !r.caughtUp(id) {
			return 0, 0, fmt.Errorf("%w: node %d is not a learner that has caught up", ErrConfInvalid, id)
		}
		next.Members[at].Learner = false
	case ch.Op == Remove:
		if id == r.cfg.ID {
			return 0, 0, ErrRemoveLeader
		}
		next.Members = slices.Delete(next.Members, at, at+1)
		next.Removed = append(next.Removed, id)
	default:
		return 0, 0, ErrConfInvalid
	}
	// Refuse a change that would leave the cluster without a working majority.
	voters, healthy := next.Voters(), 0
	for _, v := range voters {
		if v == r.cfg.ID || r.healthy(v) {
			healthy++
		}
	}
	if ch.Op != AddLearner && healthy < len(voters)/2+1 {
		return 0, 0, fmt.Errorf("%w: only %d of the %d remaining voters respond", ErrConfInvalid, healthy, len(voters))
	}
	index = r.appendEntry(next.Encode())
	r.maybeCommit() // removing a server can shrink the quorum
	r.releaseReads()
	return index, r.term, nil
}

func (r *Raft) healthy(id uint64) bool {
	pr := r.prs[id]
	return pr != nil && pr.quiet < r.cfg.ElectionTicks
}

func (r *Raft) caughtUp(id uint64) bool {
	pr := r.prs[id]
	return r.healthy(id) && pr.state == replicate && pr.match > 0 && pr.match+promoteWindow >= r.log.committed
}

// ReadyLearner returns a learner that can be promoted now, or 0.
func (r *Raft) ReadyLearner() uint64 {
	if r.role != Leader || r.transferee != 0 || r.conf().Index > r.log.committed {
		return 0
	}
	for _, m := range r.conf().Members {
		if m.Learner && r.caughtUp(m.ID) {
			return m.ID
		}
	}
	return 0
}
