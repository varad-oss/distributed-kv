// Package raft implements the Raft consensus algorithm as a pure state machine.
//
// It performs no I/O, starts no goroutines and never reads a clock. Inputs
// arrive through Tick, Step, Propose and ReadIndex; outputs are collected with
// Ready. The caller persists, sends and applies what Ready returns, then calls
// Advance. Given the same inputs and seed it always behaves identically, which
// is what makes the deterministic simulator in internal/sim possible.
package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Entry is one slot of the replicated log. Empty Data marks the no-op a new
// leader appends to commit entries from earlier terms.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// HardState must be durable before any message that depends on it is sent.
type HardState struct {
	Term uint64
	Vote uint64 // 0 means no vote
}

// MsgType identifies a message.
type MsgType uint8

const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
	MsgTimeoutNow
	MsgReadIndex
	MsgReadIndexResp
	msgEnd
)

func (t MsgType) String() string {
	names := [...]string{"?", "PreVote", "PreVoteResp", "Vote", "VoteResp", "App", "AppResp", "Heartbeat", "HeartbeatResp", "Snap", "TimeoutNow", "ReadIndex", "ReadIndexResp"}
	if int(t) < len(names) {
		return names[t]
	}
	return "?"
}

// Message is exchanged between peers. Fields are used as follows:
//
//	PreVote/Vote   LogIndex, LogTerm: the candidate's last entry
//	App            LogIndex, LogTerm: the entry preceding Entries
//	AppResp        LogIndex: highest matching index, or if Reject a hint
//	               (LogIndex, LogTerm) with Rejected naming the refused index
//	Heartbeat*     ReadSeq: read round being confirmed
//	Snap           LogIndex, LogTerm: position of the snapshot; its contents
//	               travel separately, except for Members
//	ReadIndex      ReadSeq: a follower's request; Rejected: a random number
//	               naming the follower's incarnation
//	ReadIndexResp  the same, with the read point in LogIndex and LogTerm
type Message struct {
	Type     MsgType
	From, To uint64
	Term     uint64
	LogIndex uint64
	LogTerm  uint64
	Commit   uint64
	Rejected uint64
	ReadSeq  uint64
	Reject   bool
	Force    bool // vote requested by leadership transfer: ignore the lease
	Entries  []Entry
	Members  []byte // encoded Membership at a snapshot
}

// AppendEntry encodes e onto b.
func AppendEntry(b []byte, e Entry) []byte {
	b = binary.AppendUvarint(b, e.Index)
	b = binary.AppendUvarint(b, e.Term)
	b = binary.AppendUvarint(b, uint64(len(e.Data)))
	return append(b, e.Data...)
}

// ErrDecode reports a malformed message or entry.
var ErrDecode = errors.New("raft: malformed encoding")

// Decoder reads the varint-based encodings of this package. After the first
// error every read returns zero and Err is set.
type Decoder struct {
	B   []byte
	Err error
}

func (d *Decoder) Uvarint() uint64 {
	v, n := binary.Uvarint(d.B)
	if n <= 0 {
		d.Err, d.B = ErrDecode, nil
		return 0
	}
	d.B = d.B[n:]
	return v
}

// Bytes returns a length-prefixed field aliasing the input, nil if empty.
func (d *Decoder) Bytes() []byte {
	n := d.Uvarint()
	if n > uint64(len(d.B)) {
		d.Err, d.B = ErrDecode, nil
		return nil
	}
	if n == 0 {
		return nil
	}
	b := d.B[:n:n]
	d.B = d.B[n:]
	return b
}

func (d *Decoder) Entry() Entry {
	return Entry{Index: d.Uvarint(), Term: d.Uvarint(), Data: d.Bytes()}
}

// AppendMessage encodes m onto b.
func AppendMessage(b []byte, m *Message) []byte {
	var flags byte
	if m.Reject {
		flags |= 1
	}
	if m.Force {
		flags |= 2
	}
	b = append(b, byte(m.Type), flags)
	for _, v := range [...]uint64{m.From, m.To, m.Term, m.LogIndex, m.LogTerm, m.Commit, m.Rejected, m.ReadSeq, uint64(len(m.Entries))} {
		b = binary.AppendUvarint(b, v)
	}
	for _, e := range m.Entries {
		b = AppendEntry(b, e)
	}
	b = binary.AppendUvarint(b, uint64(len(m.Members)))
	return append(b, m.Members...)
}

// DecodeMessage decodes one message. Entry data aliases b.
func DecodeMessage(b []byte) (Message, error) {
	var m Message
	if len(b) < 2 || b[0] == 0 || b[0] >= byte(msgEnd) || b[1] > 3 {
		return m, ErrDecode
	}
	m.Type, m.Reject, m.Force = MsgType(b[0]), b[1]&1 != 0, b[1]&2 != 0
	d := &Decoder{B: b[2:]}
	for _, p := range [...]*uint64{&m.From, &m.To, &m.Term, &m.LogIndex, &m.LogTerm, &m.Commit, &m.Rejected, &m.ReadSeq} {
		*p = d.Uvarint()
	}
	n := d.Uvarint()
	if n > uint64(len(d.B)) { // an entry takes at least three bytes
		return m, ErrDecode
	}
	if n > 0 {
		m.Entries = make([]Entry, 0, n)
	}
	for i := uint64(0); i < n && d.Err == nil; i++ {
		e := d.Entry()
		if e.Index != m.LogIndex+1+i {
			return m, fmt.Errorf("%w: non-contiguous entries", ErrDecode)
		}
		if IsConf(e.Data) {
			if _, err := DecodeMembership(e.Data, e.Index); err != nil {
				return m, err
			}
		}
		m.Entries = append(m.Entries, e)
	}
	if m.Members = d.Bytes(); d.Err == nil && (m.Type == MsgSnap || m.Members != nil) {
		if _, err := DecodeMembership(m.Members, m.LogIndex); err != nil {
			return m, err
		}
	}
	if d.Err == nil && len(d.B) != 0 {
		return m, fmt.Errorf("%w: trailing bytes", ErrDecode)
	}
	return m, d.Err
}
