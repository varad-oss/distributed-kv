package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// Role is a node's current role.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// ErrNotLeader is returned for requests only a leader can serve.
var ErrNotLeader = errors.New("raft: not the leader")

// Config configures a node. Time is measured in calls to Tick.
type Config struct {
	ID              uint64
	Peers           []uint64 // initial voters; empty for a node waiting to be added
	ElectionTicks   int      // minimum election timeout; actual is uniform in [n, 2n)
	HeartbeatTicks  int
	SnapshotTicks   int // give up waiting for a follower to install a snapshot
	MaxAppendBytes  int
	MaxInflightApps int
	Seed            uint64

	// Recovered state. Applied is the state machine's position; the log must
	// contain or start at it.
	Hard       HardState
	Offset     uint64
	OffsetTerm uint64
	Entries    []Entry
	Applied    uint64
	Members    *Membership // as of Applied; replaces Peers if set
}

type progressState uint8

const (
	probe     progressState = iota // find the match point, one append at a time
	replicate                      // stream appends optimistically
	snapshot                       // wait for a snapshot to be installed
)

// progress is the leader's view of one follower.
type progress struct {
	state     progressState
	match     uint64
	next      uint64
	inflight  []uint64 // last index of each unacknowledged append
	probeSent bool
	snapIndex uint64
	snapTicks int
	active    bool   // heard from since the last quorum check
	readSeq   uint64 // highest read round acknowledged
	quiet     int    // ticks since last heard from
}

func (p *progress) toProbe(next uint64) {
	p.state, p.next, p.inflight, p.probeSent = probe, max(next, p.match+1), nil, false
}

// pendingRead is a read waiting on the leader for its quorum round seq. If from
// is set it belongs to that follower, whose request was id at incarnation inc.
type pendingRead struct {
	id    uint64
	index uint64
	seq   uint64
	from  uint64
	inc   uint64
}

// Raft is one node's consensus state. It is not safe for concurrent use.
type Raft struct {
	cfg   Config
	term  uint64
	vote  uint64
	role  Role
	lead  uint64
	log   raftLog
	rng   *rand.Rand
	votes map[uint64]bool

	electionElapsed  int
	heartbeatElapsed int
	timeout          int

	prs        map[uint64]*progress // leader only
	order      []uint64             // other members, sorted, for determinism
	voters     []uint64
	confs      []*Membership // [0] is as of applied; later ones may be undone
	transferee uint64

	readSeq   uint64
	readSent  uint64
	heldReads []pendingRead // waiting for the first commit of this term
	reads     []pendingRead // waiting for a quorum to confirm leadership

	// Reads on a node that is not leader: first the leader names a read
	// point, then this node waits until it has applied that much.
	inc     uint64
	fwdSeq  uint64
	fwdSend bool
	fwd     []pendingRead
	waitApp []pendingRead

	saved    HardState // durable
	saving   bool      // a Save is in progress
	msgs     []Message // may be sent at once
	after    []Message // depend on state that may not be durable yet
	readyRds []ReadState
	restored *SnapshotMeta
}

// SnapshotMeta is a position covered by a state machine snapshot.
type SnapshotMeta struct{ Index, Term uint64 }

// ReadState answers a ReadIndex call. If OK, a read is linearizable once the
// state machine has applied Index; otherwise leadership was lost.
type ReadState struct {
	ID    uint64
	Index uint64
	OK    bool
}

// Ready is a batch of work for the caller, to be done in this order: send
// Messages, start Save if set, apply Committed, answer Reads, call Advance.
type Ready struct {
	Messages  []Message
	Save      *Save
	Committed []Entry
	Reads     []ReadState
}

// Save is state to make durable. It may complete later, while the node carries
// on: the caller installs Snapshot if set, saves Hard and Entries, then calls
// Saved and sends the messages it returns. No further Save is issued until
// then; work arriving meanwhile accumulates into the next one.
type Save struct {
	Snapshot *SnapshotMeta // must be installed before Committed is applied
	Hard     HardState
	Entries  []Entry
	after    []Message
}

// New restores a node from persisted state.
func New(cfg Config) (*Raft, error) {
	if cfg.ID == 0 || slices.Contains(cfg.Peers, 0) {
		return nil, errors.New("raft: node IDs must be non-zero")
	}
	if cfg.HeartbeatTicks <= 0 || cfg.ElectionTicks <= cfg.HeartbeatTicks {
		return nil, errors.New("raft: election timeout must exceed the heartbeat interval")
	}
	r := &Raft{cfg: cfg, term: cfg.Hard.Term, vote: cfg.Hard.Vote, saved: cfg.Hard,
		rng: rand.New(rand.NewPCG(cfg.Seed, cfg.ID))}
	r.log = raftLog{offset: cfg.Offset, offsetTerm: cfg.OffsetTerm, entries: cfg.Entries, bytes: size(cfg.Entries)}
	if cfg.Applied < cfg.Offset || cfg.Applied > r.log.last() {
		return nil, fmt.Errorf("raft: applied index %d outside log (%d, %d]", cfg.Applied, cfg.Offset, r.log.last())
	}
	r.log.stable, r.log.committed, r.log.applied = r.log.last(), cfg.Applied, cfg.Applied
	members := cfg.Members
	if members == nil {
		members = &Membership{}
		for _, p := range slices.Sorted(slices.Values(cfg.Peers)) {
			if members.Find(p) != nil {
				return nil, errors.New("raft: duplicate node ID")
			}
			members.Members = append(members.Members, Member{ID: p})
		}
	}
	r.confs = []*Membership{members}
	for _, e := range cfg.Entries {
		if e.Index > cfg.Applied && IsConf(e.Data) {
			m, err := DecodeMembership(e.Data, e.Index)
			if err != nil {
				return nil, err
			}
			r.confs = append(r.confs, m)
		}
	}
	r.inc = r.rng.Uint64()
	r.reconfigure()
	r.resetTimeout()
	return r, nil
}

func (r *Raft) quorum() int { return len(r.voters)/2 + 1 }

func (r *Raft) resetTimeout() {
	r.electionElapsed = 0
	r.timeout = r.cfg.ElectionTicks + r.rng.IntN(r.cfg.ElectionTicks)
}

// Status is a snapshot of observable state.
type Status struct {
	ID, Term, Leader                     uint64
	Role                                 Role
	Commit, Applied, LastIndex, FirstLog uint64
	Match                                map[uint64]uint64 // leader only
	Members                              *Membership
}

// Status returns the current state.
func (r *Raft) Status() Status {
	s := Status{ID: r.cfg.ID, Term: r.term, Leader: r.lead, Role: r.role, Commit: r.log.committed,
		Applied: r.log.applied, LastIndex: r.log.last(), FirstLog: r.log.offset + 1, Members: r.conf()}
	if r.role == Leader {
		s.Match = map[uint64]uint64{r.cfg.ID: r.log.stable}
		for id, p := range r.prs {
			s.Match[id] = p.match
		}
	}
	return s
}

// ---- role changes ----

func (r *Raft) reset(term uint64) {
	if term != r.term {
		r.term, r.vote = term, 0
	}
	r.lead, r.votes, r.prs, r.transferee = 0, nil, nil, 0
	r.heartbeatElapsed = 0
	for _, rds := range [][]pendingRead{r.heldReads, r.reads, r.fwd} {
		for _, rd := range rds {
			if rd.from == 0 { // followers notice the change of leader themselves
				r.readyRds = append(r.readyRds, ReadState{ID: rd.id})
			}
		}
	}
	r.heldReads, r.reads, r.fwd, r.fwdSend = nil, nil, nil, false
	r.resetTimeout()
}

func (r *Raft) becomeFollower(term, lead uint64) {
	r.reset(term)
	r.role, r.lead = Follower, lead
}

// campaign starts a pre-election or a real one. The pre-vote round (Raft
// thesis §9.6) asks whether an election could be won without disturbing
// anyone's term, so a node returning from a partition cannot depose a healthy
// leader.
func (r *Raft) campaign(pre, force bool) {
	if r.restored != nil {
		return // the state machine is still waiting for a snapshot
	}
	if !r.conf().voter(r.cfg.ID) {
		r.becomeFollower(r.term, 0) // a learner, removed, or not yet added
		return
	}
	term := r.term + 1
	typ := MsgVote
	if pre {
		r.reset(r.term)
		r.role, typ = PreCandidate, MsgPreVote
	} else {
		r.reset(term)
		r.role, r.vote = Candidate, r.cfg.ID
	}
	r.votes = map[uint64]bool{r.cfg.ID: true}
	if r.tally() {
		return
	}
	for _, p := range r.voters {
		if p == r.cfg.ID {
			continue
		}
		r.sendAfter(Message{Type: typ, To: p, Term: term, LogIndex: r.log.last(), LogTerm: r.log.lastTerm(), Force: force})
	}
}

// tally acts on the votes so far and reports whether the round ended.
func (r *Raft) tally() bool {
	yes, no := 0, 0
	for _, id := range r.voters { // others' votes do not count
		if v, ok := r.votes[id]; ok && v {
			yes++
		} else if ok {
			no++
		}
	}
	switch {
	case yes >= r.quorum():
		if r.role == PreCandidate {
			r.campaign(false, false)
		} else {
			r.becomeLeader()
		}
		return true
	case no >= r.quorum():
		r.becomeFollower(r.term, 0)
		return true
	}
	return false
}

func (r *Raft) becomeLeader() {
	r.reset(r.term)
	r.role, r.lead = Leader, r.cfg.ID
	r.prs = make(map[uint64]*progress, len(r.order))
	for _, p := range r.order {
		r.prs[p] = &progress{next: r.log.last() + 1, active: true}
	}
	r.readSent = r.readSeq
	// Entries from earlier terms commit only once an entry of this term does
	// (§5.4.2); the no-op makes that happen without waiting for a client.
	r.appendEntry(nil)
}

func (r *Raft) appendEntry(data []byte) uint64 {
	i := r.log.last() + 1
	r.append([]Entry{{Index: i, Term: r.term, Data: data}})
	return i
}

// ---- inputs ----

// Tick advances logical time by one unit.
func (r *Raft) Tick() {
	r.electionElapsed++
	if r.role != Leader {
		if r.electionElapsed >= r.timeout {
			r.campaign(true, false)
		}
		r.fwdSend = r.fwdSend || len(r.fwd) > 0 // the request or its answer was lost
		return
	}
	for _, p := range r.order {
		r.prs[p].quiet++
		if pr := r.prs[p]; pr.state == snapshot {
			if pr.snapTicks++; pr.snapTicks > r.cfg.SnapshotTicks {
				pr.toProbe(pr.match + 1)
			}
		}
	}
	if r.electionElapsed >= r.cfg.ElectionTicks {
		// Check quorum: a leader that cannot reach a majority steps down, so
		// clients stop waiting on it and learn to look elsewhere.
		r.electionElapsed, r.transferee = 0, 0
		n := 0
		for _, id := range r.voters {
			if id == r.cfg.ID || r.prs[id].active {
				n++
			}
		}
		for _, pr := range r.prs {
			pr.active = false
		}
		if n < r.quorum() {
			r.becomeFollower(r.term, 0)
			return
		}
	}
	if r.heartbeatElapsed++; r.heartbeatElapsed >= r.cfg.HeartbeatTicks {
		r.heartbeatElapsed = 0
		r.broadcastHeartbeat()
	}
}

// Propose appends a command to the log if this node is leader. The command is
// committed only when an entry with the returned index and term is applied.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	if IsConf(data) {
		return 0, 0, ErrConfInvalid // only ProposeChange may make these
	}
	if r.role != Leader || r.transferee != 0 {
		return 0, 0, ErrNotLeader
	}
	return r.appendEntry(data), r.term, nil
}

// ReadIndex asks for a linearizable read point (Raft thesis §6.4). The answer
// arrives in Ready.Reads with the same id. Any node that knows a leader can ask;
// others forward the question to it. Requests made between two calls to
// Ready share one round of heartbeats.
func (r *Raft) ReadIndex(id uint64) error {
	switch {
	case r.role == Leader:
		r.leaderRead(pendingRead{id: id})
	case r.lead == 0:
		return ErrNotLeader
	default: // ask the leader, with everything else asked before the next Ready
		r.fwd = append(r.fwd, pendingRead{id: id, seq: r.fwdSeq + 1})
		r.fwdSend = true
	}
	return nil
}

func (r *Raft) leaderRead(rd pendingRead) {
	if t, _ := r.log.term(r.log.committed); t != r.term {
		// Until an entry of this term commits, the commit index may lag
		// writes acknowledged by the previous leader.
		r.heldReads = append(r.heldReads, rd)
		return
	}
	r.addRead(rd)
}

func (r *Raft) addRead(rd pendingRead) {
	if r.readSeq == r.readSent {
		r.readSeq++
	}
	rd.index, rd.seq = r.log.committed, r.readSeq
	r.reads = append(r.reads, rd)
}

// TransferLeadership asks a caught-up peer to take over. It is best effort and
// is abandoned after an election timeout.
func (r *Raft) TransferLeadership() {
	if r.role != Leader || r.transferee != 0 {
		return
	}
	var best uint64
	for _, p := range r.voters {
		if pr := r.prs[p]; pr != nil && pr.active && (best == 0 || pr.match > r.prs[best].match) {
			best = p
		}
	}
	if best != 0 {
		r.transferee, r.electionElapsed = best, 0
		r.maybeFinishTransfer(best)
	}
}

func (r *Raft) maybeFinishTransfer(from uint64) {
	if r.transferee == from && r.prs[from].match == r.log.last() {
		r.sendAfter(Message{Type: MsgTimeoutNow, To: from, Term: r.term})
	}
}

// Step handles a message from a peer.
func (r *Raft) Step(m Message) {
	// Senders need not be members as far as this node knows: its configuration
	// may be older than theirs (Raft thesis §4.1).
	if m.To != r.cfg.ID || m.From == r.cfg.ID || m.From == 0 {
		return
	}
	switch {
	case m.Term > r.term:
		isVote := m.Type == MsgVote || m.Type == MsgPreVote
		if isVote && !m.Force && r.lead != 0 && r.electionElapsed < r.cfg.ElectionTicks {
			return // the current leader is alive as far as we know
		}
		if m.Type == MsgPreVote || (m.Type == MsgPreVoteResp && !m.Reject) {
			break // these carry a hypothetical term
		}
		var lead uint64
		if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
			lead = m.From
		}
		r.becomeFollower(m.Term, lead)
	case m.Term < r.term:
		switch m.Type {
		case MsgApp, MsgHeartbeat, MsgSnap:
			// Tell a stale leader about the newer term.
			r.sendAfter(Message{Type: MsgAppResp, To: m.From, Term: r.term, Reject: true})
		case MsgPreVote:
			r.sendAfter(Message{Type: MsgPreVoteResp, To: m.From, Term: r.term, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote:
		grant := m.Term > r.term && r.log.upToDate(m.LogIndex, m.LogTerm)
		resp := Message{Type: MsgPreVoteResp, To: m.From, Term: r.term, Reject: true}
		if grant {
			resp.Term, resp.Reject = m.Term, false
		}
		r.sendAfter(resp)
	case MsgVote:
		free := r.vote == m.From || (r.vote == 0 && r.lead == 0)
		grant := free && r.log.upToDate(m.LogIndex, m.LogTerm)
		if grant {
			r.vote = m.From
			r.electionElapsed = 0
		}
		r.sendAfter(Message{Type: MsgVoteResp, To: m.From, Term: r.term, Reject: !grant})
	case MsgPreVoteResp:
		if r.role == PreCandidate && (m.Reject || m.Term == r.term+1) {
			r.votes[m.From] = !m.Reject
			r.tally()
		}
	case MsgVoteResp:
		if r.role == Candidate {
			r.votes[m.From] = !m.Reject
			r.tally()
		}
	case MsgApp, MsgHeartbeat, MsgSnap:
		if r.role == Leader {
			panic(fmt.Sprintf("raft: two leaders in term %d: %d and %d", r.term, r.cfg.ID, m.From))
		}
		if r.role != Follower {
			r.becomeFollower(r.term, m.From)
		}
		r.lead, r.electionElapsed = m.From, 0
		switch m.Type {
		case MsgApp:
			r.handleAppend(m)
		case MsgHeartbeat:
			r.log.commitTo(min(m.Commit, r.log.last()))
			resp := Message{Type: MsgHeartbeatResp, To: m.From, Term: r.term, ReadSeq: m.ReadSeq}
			if r.saved == (HardState{r.term, r.vote}) {
				r.send(resp) // so that reads do not wait for unrelated log writes
			} else {
				r.sendAfter(resp)
			}
		case MsgSnap:
			r.handleSnapshot(m)
		}
	case MsgAppResp:
		if r.role == Leader && r.prs[m.From] != nil {
			r.handleAppendResp(m)
		}
	case MsgHeartbeatResp:
		if r.role == Leader && r.prs[m.From] != nil {
			r.handleHeartbeatResp(m)
		}
	case MsgReadIndex:
		if r.role == Leader && r.prs[m.From] != nil {
			r.leaderRead(pendingRead{id: m.ReadSeq, from: m.From, inc: m.Rejected})
		}
	case MsgReadIndexResp:
		// An answer to an earlier life of this node could name an old point.
		if r.role != Leader && m.Rejected == r.inc {
			r.handleReadIndexResp(m)
		}
	case MsgTimeoutNow:
		if r.role == Follower {
			r.campaign(false, true)
		}
	}
}

// ---- follower ----

func (r *Raft) handleAppend(m Message) {
	resp := Message{Type: MsgAppResp, To: m.From, Term: r.term}
	if m.LogIndex < r.log.committed {
		// Everything committed matches the leader by definition.
		resp.LogIndex = r.log.committed
		r.sendAfter(resp)
		return
	}
	if !r.log.matches(m.LogIndex, m.LogTerm) {
		resp.Reject, resp.Rejected = true, m.LogIndex
		resp.LogIndex, resp.LogTerm = r.log.lastWithTermAtMost(m.LogIndex, m.LogTerm)
		r.sendAfter(resp)
		return
	}
	// Skip entries already present. Truncating only on a real conflict matters:
	// a delayed, shorter append must not erase entries already acknowledged.
	for i, e := range m.Entries {
		if !r.log.matches(e.Index, e.Term) {
			r.append(m.Entries[i:])
			break
		}
	}
	lastNew := m.LogIndex + uint64(len(m.Entries))
	r.log.commitTo(min(m.Commit, lastNew))
	resp.LogIndex = lastNew
	r.sendAfter(resp)
}

func (r *Raft) handleSnapshot(m Message) {
	resp := Message{Type: MsgAppResp, To: m.From, Term: r.term}
	switch {
	case m.LogIndex <= r.log.committed:
	case r.log.matches(m.LogIndex, m.LogTerm):
		r.log.commitTo(m.LogIndex) // already have these entries
	default:
		members, err := DecodeMembership(m.Members, m.LogIndex)
		if err != nil {
			return
		}
		r.log.restore(m.LogIndex, m.LogTerm)
		r.confs = []*Membership{members}
		r.reconfigure()
		r.restored = &SnapshotMeta{m.LogIndex, m.LogTerm}
	}
	resp.LogIndex = r.log.committed
	r.sendAfter(resp)
}

func (r *Raft) handleReadIndexResp(m Message) {
	// The leader has committed this entry, so if it is here too, so has this
	// node. Knowing now saves waiting for the next heartbeat.
	if r.log.matches(m.LogIndex, m.LogTerm) {
		r.log.commitTo(m.LogIndex)
	}
	i := 0
	for ; i < len(r.fwd) && r.fwd[i].seq <= m.ReadSeq; i++ {
		r.waitApp = append(r.waitApp, pendingRead{id: r.fwd[i].id, index: m.LogIndex})
	}
	r.fwd = r.fwd[i:]
}

// ---- leader ----

func (r *Raft) handleAppendResp(m Message) {
	pr := r.prs[m.From]
	pr.active, pr.quiet = true, 0
	if m.Reject {
		if m.Rejected <= pr.match || (pr.state == probe && m.Rejected != pr.next-1) || pr.state == snapshot {
			return // answers an append we have moved on from
		}
		next, _ := r.log.lastWithTermAtMost(m.LogIndex, m.LogTerm)
		if m.LogIndex < r.log.offset {
			next = m.LogIndex // compacted here: a snapshot will be needed
		}
		pr.toProbe(min(next+1, m.Rejected))
		return
	}
	advanced := m.LogIndex > pr.match
	pr.match = max(pr.match, m.LogIndex)
	pr.next = max(pr.next, pr.match+1)
	switch pr.state {
	case probe:
		if advanced || pr.probeSent {
			pr.state, pr.probeSent, pr.next = replicate, false, pr.match+1
		}
	case replicate:
		i := 0
		for i < len(pr.inflight) && pr.inflight[i] <= m.LogIndex {
			i++
		}
		pr.inflight = pr.inflight[i:]
	case snapshot:
		if pr.match >= pr.snapIndex {
			pr.toProbe(pr.match + 1)
			pr.state = replicate
		}
	}
	if advanced {
		r.maybeCommit()
		r.maybeFinishTransfer(m.From)
	}
}

func (r *Raft) handleHeartbeatResp(m Message) {
	pr := r.prs[m.From]
	pr.active, pr.quiet, pr.probeSent = true, 0, false
	pr.readSeq = max(pr.readSeq, m.ReadSeq)
	if pr.state == replicate && pr.match < r.log.last() {
		// Something may have been lost. If the window is full open it by one,
		// then send whatever is next, even if empty: a follower with a gap
		// rejects it, which restarts probing.
		if len(pr.inflight) >= r.cfg.MaxInflightApps {
			pr.inflight = pr.inflight[1:]
		}
		r.sendAppend(m.From, true)
	}
	r.releaseReads()
}

// quorumValue returns the highest value reached by a majority of voters, where mine is
// this node's value and f gives the others'.
func (r *Raft) quorumValue(mine uint64, f func(*progress) uint64) uint64 {
	vals := make([]uint64, 0, len(r.voters))
	for _, id := range r.voters {
		if id == r.cfg.ID {
			vals = append(vals, mine)
		} else {
			vals = append(vals, f(r.prs[id]))
		}
	}
	slices.Sort(vals)
	return vals[len(vals)-r.quorum()]
}

func (r *Raft) maybeCommit() {
	i := r.quorumValue(r.log.stable, func(p *progress) uint64 { return p.match })
	// Only entries of the current term commit by counting replicas (§5.4.2,
	// Figure 8); earlier ones commit along with them.
	if t, ok := r.log.term(i); !ok || t != r.term || !r.log.commitTo(i) {
		return
	}
	for _, rd := range r.heldReads {
		r.addRead(rd)
	}
	r.heldReads = nil
}

func (r *Raft) releaseReads() {
	confirmed := r.quorumValue(r.readSent, func(p *progress) uint64 { return p.readSeq })
	i := 0
	for ; i < len(r.reads) && r.reads[i].seq <= confirmed; i++ {
		rd := r.reads[i]
		if rd.from == 0 {
			r.readyRds = append(r.readyRds, ReadState{ID: rd.id, Index: rd.index, OK: true})
			continue
		}
		t, _ := r.log.term(rd.index)
		r.send(Message{Type: MsgReadIndexResp, To: rd.from, Term: r.term, ReadSeq: rd.id, Rejected: rd.inc, LogIndex: rd.index, LogTerm: t})
	}
	r.reads = r.reads[i:]
}

func (r *Raft) broadcastHeartbeat() {
	r.readSent = r.readSeq
	for _, p := range r.order {
		// Never tell a follower to commit past what it is known to hold.
		r.send(Message{Type: MsgHeartbeat, To: p, Term: r.term, Commit: min(r.log.committed, r.prs[p].match), ReadSeq: r.readSeq})
	}
}

// sendAppend sends the next entries, or a snapshot if they are gone. It
// reports whether more could be sent.
func (r *Raft) sendAppend(to uint64, allowEmpty bool) bool {
	pr := r.prs[to]
	switch pr.state {
	case snapshot:
		return false
	case probe:
		if pr.probeSent {
			return false
		}
	case replicate:
		if len(pr.inflight) >= r.cfg.MaxInflightApps {
			return false
		}
	}
	prev := pr.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		pr.state, pr.snapIndex, pr.snapTicks = snapshot, r.log.applied, 0
		t, _ := r.log.term(r.log.applied)
		r.send(Message{Type: MsgSnap, To: to, Term: r.term, LogIndex: r.log.applied, LogTerm: t, Members: r.confs[0].Encode()})
		return false
	}
	es := r.log.limited(prev, r.log.last(), r.cfg.MaxAppendBytes)
	if len(es) == 0 && !allowEmpty && pr.state == replicate {
		return false
	}
	r.send(Message{Type: MsgApp, To: to, Term: r.term, LogIndex: prev, LogTerm: prevTerm, Commit: r.log.committed, Entries: es})
	if pr.state == probe {
		pr.probeSent = true
		return false
	}
	if len(es) > 0 {
		pr.next = es[len(es)-1].Index + 1
		pr.inflight = append(pr.inflight, pr.next-1)
	}
	return pr.next <= r.log.last()
}

// ReportSnapshot tells the leader how sending a snapshot went. On success the
// follower's own acknowledgement resumes replication.
func (r *Raft) ReportSnapshot(to uint64, ok bool) {
	if r.role == Leader && !ok {
		if pr := r.prs[to]; pr != nil && pr.state == snapshot {
			pr.toProbe(pr.match + 1)
			pr.probeSent = true // wait for a heartbeat before retrying
		}
	}
}

// ---- outputs ----

func (r *Raft) send(m Message)      { m.From = r.cfg.ID; r.msgs = append(r.msgs, m) }
func (r *Raft) sendAfter(m Message) { m.From = r.cfg.ID; r.after = append(r.after, m) }

// Ready collects outstanding work. It returns false if there is none.
func (r *Raft) Ready() (Ready, bool) {
	if r.role == Leader {
		if r.readSeq > r.readSent {
			r.broadcastHeartbeat()
			r.releaseReads() // immediately true in a single-node cluster
		}
		// Appends are generated here, not in Propose, so that all proposals
		// since the last Ready travel together.
		for _, p := range r.order {
			for r.sendAppend(p, false) {
			}
		}
	} else if r.fwdSend && r.lead != 0 {
		r.fwdSeq++
		r.fwdSend = false
		r.send(Message{Type: MsgReadIndex, To: r.lead, Term: r.term, ReadSeq: r.fwdSeq, Rejected: r.inc})
	}
	hs := HardState{r.term, r.vote}
	unsaved := hs != r.saved || r.log.stable < r.log.last() || r.restored != nil
	rd := Ready{}
	switch {
	case r.saving:
	case unsaved:
		rd.Save = &Save{Snapshot: r.restored, Hard: hs, Entries: r.log.slice(r.log.stable, r.log.last()), after: r.after}
		r.saving, r.after, r.restored = true, nil, nil
	default:
		r.msgs = append(r.msgs, r.after...)
		r.after = nil
	}
	if r.restored == nil {
		// A committed entry is safe on a majority, so it can be applied even
		// if this node's own copy is not durable yet.
		rd.Committed = r.log.slice(r.log.applied, r.log.committed)
		r.waitApp = slices.DeleteFunc(r.waitApp, func(p pendingRead) bool {
			if p.index > r.log.committed {
				return false
			}
			r.readyRds = append(r.readyRds, ReadState{ID: p.id, Index: p.index, OK: true})
			return true
		})
	}
	rd.Reads = r.readyRds
	rd.Messages = r.msgs
	r.msgs, r.readyRds = nil, nil
	return rd, len(rd.Messages)+len(rd.Committed)+len(rd.Reads) > 0 || rd.Save != nil
}

// PendingSnapshot returns the snapshot Raft has accepted but not yet handed out
// in a Save, or nil.
func (r *Raft) PendingSnapshot() *SnapshotMeta { return r.restored }

// Advance records that Committed has been applied.
func (r *Raft) Advance(rd Ready) {
	if n := len(rd.Committed); n > 0 {
		r.log.applied = rd.Committed[n-1].Index
		for len(r.confs) > 1 && r.confs[1].Index <= r.log.applied {
			r.confs = r.confs[1:]
		}
	}
}

// Saved records that s is durable and returns messages that may now be sent.
func (r *Raft) Saved(s *Save) []Message {
	r.saving, r.saved = false, s.Hard
	// The log may have changed while s was being written. Whatever no longer
	// matches will be overwritten by the next Save.
	for i := len(s.Entries) - 1; i >= 0; i-- {
		if e := s.Entries[i]; r.log.matches(e.Index, e.Term) {
			if e.Index > r.log.stable {
				r.log.stable = e.Index
				if r.role == Leader {
					r.maybeCommit()
				}
			}
			break
		}
	}
	return s.after
}

// Compact drops log entries up to index, which must already be applied and
// durable in the state machine.
func (r *Raft) Compact(index uint64) SnapshotMeta {
	r.log.compact(index)
	return SnapshotMeta{r.log.offset, r.log.offsetTerm}
}

// LogBytes is the memory held by log entries.
func (r *Raft) LogBytes() int { return r.log.bytes }

// LogTail returns the index to compact to so that at most limit bytes remain.
func (r *Raft) LogTail(limit int) uint64 { return r.log.tail(limit) }
