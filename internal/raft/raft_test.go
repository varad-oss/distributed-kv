package raft

import (
	"bytes"
	"flag"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
)

var seeds = flag.Int("seeds", 400, "number of random fault schedules")

// disk is what a node has durably saved. The state machine is modelled as the
// list of applied entries, assumed durable up to snap.
type disk struct {
	hard    HardState
	base    SnapshotMeta
	entries []Entry
}

func (d *disk) save(rd *Save) {
	if rd.Snapshot != nil {
		d.base, d.entries = *rd.Snapshot, nil
	}
	d.hard = rd.Hard
	if len(rd.Entries) > 0 {
		at := rd.Entries[0].Index - d.base.Index - 1
		d.entries = append(append([]Entry(nil), d.entries[:at]...), rd.Entries...)
	}
}

// cluster runs raw Raft nodes over a scriptable network and checks the paper's
// safety properties as it goes.
type cluster struct {
	t       testing.TB
	ids     []uint64
	n       map[uint64]*Raft
	d       map[uint64]*disk
	net     []Message
	drop    func(Message) bool
	chosen  map[uint64]Entry  // by index: State Machine Safety
	leaders map[uint64]uint64 // by term: Election Safety
	reads   map[uint64]ReadState
	seed    uint64
	slow    func() bool      // if set and true, a save stays in progress
	saving  map[uint64]*Save // by node
}

func newCluster(t testing.TB, size int, seed uint64) *cluster {
	c := &cluster{t: t, n: map[uint64]*Raft{}, d: map[uint64]*disk{}, chosen: map[uint64]Entry{},
		leaders: map[uint64]uint64{}, reads: map[uint64]ReadState{}, seed: seed, saving: map[uint64]*Save{}}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, uint64(i))
	}
	for _, id := range c.ids {
		c.d[id] = &disk{}
		c.start(id)
	}
	return c
}

func (c *cluster) start(id uint64) {
	d := c.d[id]
	c.seed++
	r, err := New(Config{ID: id, Peers: c.ids, ElectionTicks: 10, HeartbeatTicks: 1, SnapshotTicks: 20,
		MaxAppendBytes: 200, MaxInflightApps: 4, Seed: c.seed, Hard: d.hard, Offset: d.base.Index,
		OffsetTerm: d.base.Term, Entries: append([]Entry(nil), d.entries...), Applied: d.base.Index})
	if err != nil {
		c.t.Fatal(err)
	}
	c.n[id] = r
}

// pump handles all outstanding Ready work on one node.
func (c *cluster) pump(id uint64) {
	r := c.n[id]
	for r != nil {
		rd, ok := r.Ready()
		if !ok {
			break
		}
		if r.role == Leader {
			if prev, ok := c.leaders[r.term]; ok && prev != id {
				c.t.Fatalf("term %d has two leaders: %d and %d", r.term, prev, id)
			}
			if _, seen := c.leaders[r.term]; !seen {
				c.leaders[r.term] = id
				for i, e := range c.chosen { // Leader Completeness
					if i > r.log.offset && !r.log.matches(i, e.Term) {
						c.t.Fatalf("leader %d of term %d lacks committed entry %d", id, r.term, i)
					}
				}
			}
		}
		c.net = append(c.net, rd.Messages...)
		if rd.Save != nil {
			c.saving[id] = rd.Save
			if c.slow == nil || !c.slow() {
				c.finishSave(id)
			}
		}
		for _, e := range rd.Committed {
			if p, ok := c.chosen[e.Index]; ok && (p.Term != e.Term || !bytes.Equal(p.Data, e.Data)) {
				c.t.Fatalf("node %d applied %+v at %d, another applied %+v", id, e, e.Index, p)
			}
			c.chosen[e.Index] = e
		}
		for _, rs := range rd.Reads {
			c.reads[rs.ID] = rs
		}
		r.Advance(rd)
	}
}

func (c *cluster) finishSave(id uint64) {
	if s := c.saving[id]; s != nil {
		delete(c.saving, id)
		c.d[id].save(s)
		c.net = append(c.net, c.n[id].Saved(s)...)
	}
}

// settle delivers messages until the network is quiet.
func (c *cluster) settle() {
	for _, id := range c.ids {
		c.pump(id)
	}
	for n := 0; len(c.net) > 0; n++ {
		if n > 100000 {
			c.t.Fatal("message storm")
		}
		m := c.net[0]
		c.net = c.net[1:]
		if c.drop == nil || !c.drop(m) {
			c.deliver(m)
		}
	}
}

func (c *cluster) deliver(m Message) {
	if r := c.n[m.To]; r != nil {
		dec, err := DecodeMessage(AppendMessage(nil, &m)) // exercise the codec too
		if err != nil {
			c.t.Fatal(err)
		}
		r.Step(dec)
		c.pump(m.To)
	}
}

func (c *cluster) tick(n int) {
	for ; n > 0; n-- {
		for _, id := range c.ids {
			if c.n[id] != nil {
				c.n[id].Tick()
			}
		}
		c.settle()
	}
}

func (c *cluster) elect(id uint64) *Raft {
	c.n[id].campaign(false, true)
	c.settle()
	if c.n[id].role != Leader {
		c.t.Fatalf("node %d not elected", id)
	}
	return c.n[id]
}

func isolate(ids ...uint64) func(Message) bool {
	return func(m Message) bool {
		for _, id := range ids {
			if m.From == id || m.To == id {
				return true
			}
		}
		return false
	}
}

func propose(t testing.TB, r *Raft, s string) uint64 {
	t.Helper()
	i, _, err := r.Propose([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return i
}

// TestRandomFaults explores random schedules of loss, duplication, reordering,
// crashes, partitions, compaction and transfers.
func TestRandomFaults(t *testing.T) {
	for seed := range uint64(*seeds) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 99))
			c := newCluster(t, 3+2*rng.IntN(2), seed*1000)
			cut := map[uint64]bool{}
			c.slow = func() bool { return rng.IntN(2) == 0 }
			for i := 0; i < 6000; i++ {
				id := c.ids[rng.IntN(len(c.ids))]
				r := c.n[id]
				switch x := rng.IntN(1000); {
				case x < 250:
					if r != nil {
						r.Tick()
						c.pump(id)
					}
				case x < 350:
					if r != nil {
						c.finishSave(id)
						c.pump(id)
					}
				case x < 900:
					if len(c.net) > 0 {
						j := rng.IntN(min(len(c.net), 20)) // reorder
						m := c.net[j]
						if rng.IntN(20) != 0 { // else leave it to be delivered again
							c.net = append(c.net[:j:j], c.net[j+1:]...)
						}
						if rng.IntN(20) != 0 && !cut[m.From] && !cut[m.To] {
							c.deliver(m)
						}
					}
				case x < 960:
					if r != nil {
						_, _, _ = r.Propose(fmt.Appendf(nil, "%d", i))
						if rng.IntN(3) == 0 {
							c.pump(id)
						}
					}
				case x < 970:
					if r == nil {
						c.start(id)
					} else {
						c.n[id] = nil // crash: unsaved state is gone, or not quite
						if s := c.saving[id]; s != nil && rng.IntN(2) == 0 {
							c.d[id].save(s)
						}
						delete(c.saving, id)
					}
				case x < 980:
					cut[id] = !cut[id]
				case x < 985:
					if r != nil {
						r.TransferLeadership()
						c.pump(id)
					}
				default:
					if r != nil {
						b := r.Compact(r.log.applied)
						d := c.d[id]
						if b.Index > d.base.Index && c.saving[id] == nil {
							d.entries, d.base = append([]Entry(nil), d.entries[b.Index-d.base.Index:]...), b
						}
					}
				}
			}
			// Liveness: once faults stop, everyone converges.
			c.slow = nil
			for _, id := range c.ids {
				if c.n[id] != nil {
					c.finishSave(id)
				}
			}
			for _, id := range c.ids {
				if c.n[id] == nil {
					c.start(id)
				}
			}
			c.tick(120)
			for _, r := range c.n {
				if r.role == Leader {
					propose(t, r, "final")
				}
			}
			c.tick(5)
			want := c.n[1].log
			if string(c.chosen[want.committed].Data) != "final" {
				t.Fatal("cluster did not recover")
			}
			for _, r := range c.n {
				if r.log.applied != want.applied || r.log.last() != want.last() {
					t.Fatalf("node %d at %d/%d, node 1 at %d/%d", r.cfg.ID, r.log.applied, r.log.last(), want.applied, want.last())
				}
			}
		})
	}
}

func TestNothingCommitsWithoutAQuorum(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	c.drop = isolate(1)
	i := propose(t, r, "x")
	c.settle()
	if r.log.committed >= i {
		t.Fatal("committed without a quorum")
	}
	c.tick(25)
	if r.role == Leader {
		t.Fatal("isolated leader did not step down")
	}
}

func TestStaleRepliesAreIgnored(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.n[1]
	r.campaign(false, true)
	r.campaign(false, true) // term 2
	r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1})
	if r.role == Leader {
		t.Fatal("elected with a vote from an earlier term")
	}
	r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 2})
	i := propose(t, r, "x")
	r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, LogIndex: i})
	if r.log.committed != 0 {
		t.Fatal("committed on an acknowledgement from an earlier term")
	}
}

func TestOneVotePerTerm(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.n[1]
	r.campaign(false, true) // votes for itself in term 1
	r.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: 1})
	r.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 1, LogIndex: 9, LogTerm: 9})
	rd, _ := r.Ready()
	after := r.Saved(rd.Save)
	if m := after[len(after)-1]; m.Type != MsgVoteResp || !m.Reject {
		t.Fatalf("second vote in one term: %+v", m)
	}
}

// Figure 8 of the Raft paper: an entry from an old term, even on a majority,
// is not committed until an entry of the current term is.
func TestFigure8(t *testing.T) {
	c := newCluster(t, 3, 1)
	old := []Entry{{Index: 1, Term: 1, Data: []byte("old")}}
	c.d[1] = &disk{hard: HardState{Term: 3}, entries: old}
	c.start(1)
	r := c.n[1]
	r.campaign(false, true)
	r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 4})
	rd, _ := r.Ready()
	r.Saved(rd.Save)
	r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, LogIndex: 1})
	if r.log.committed != 0 {
		t.Fatal("committed an entry from an earlier term by counting replicas")
	}
	r.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, LogIndex: 2})
	if r.log.committed != 2 {
		t.Fatalf("committed = %d, want 2", r.log.committed)
	}
}

// A shorter append delayed in the network must not truncate a longer one that
// has already been acknowledged.
func TestDelayedAppendDoesNotTruncate(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.n[2]
	es := []Entry{{1, 1, []byte("a")}, {2, 1, []byte("b")}, {3, 1, []byte("c")}}
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: es})
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: es[:1]})
	if r.log.last() != 3 {
		t.Fatalf("log shrank to %d", r.log.last())
	}
}

// Election restriction (§5.4.1): a voter refuses candidates whose log is behind
// its own, comparing the last term first and then the length.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	for _, tc := range []struct {
		index, term uint64
		grant       bool
	}{
		{3, 2, true},  // identical
		{4, 2, true},  // longer
		{1, 3, true},  // shorter, but a later term
		{2, 2, false}, // shorter
		{9, 1, false}, // longer, but an earlier term
	} {
		r := newCluster(t, 3, 1).n[1]
		r.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, Entries: []Entry{{1, 1, nil}, {2, 2, nil}, {3, 2, nil}}})
		rd, _ := r.Ready()
		r.Saved(rd.Save)
		r.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 5, LogIndex: tc.index, LogTerm: tc.term, Force: true})
		rd, _ = r.Ready()
		msgs := append(rd.Messages, r.Saved(rd.Save)...)
		if len(msgs) != 1 || msgs[0].Type != MsgVoteResp || msgs[0].Reject == tc.grant {
			t.Errorf("candidate at (%d, term %d): want grant=%v, got %+v", tc.index, tc.term, tc.grant, msgs)
		}
	}
}

// While a save is in progress the log it came from can be overwritten. Its
// completion must not mark the replacement entries durable.
func TestSaveOvertakenByConflict(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.n[2]
	r.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{1, 1, nil}, {2, 1, nil}, {3, 1, nil}}})
	rd, _ := r.Ready()
	r.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 2, LogIndex: 1, LogTerm: 1, Entries: []Entry{{2, 2, nil}, {3, 2, nil}}})
	if _, more := r.Ready(); more {
		t.Fatal("second save issued, or reply sent, while the first is in progress")
	}
	r.Saved(rd.Save)
	if r.log.stable != 1 {
		t.Fatalf("stable = %d, want 1", r.log.stable)
	}
	rd, _ = r.Ready()
	if rd.Save == nil || len(rd.Save.Entries) != 2 || rd.Save.Entries[0].Term != 2 {
		t.Fatalf("next save: %+v", rd.Save)
	}
}

func TestPreVoteKeepsTermStable(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	term := r.term
	c.drop = isolate(3)
	c.tick(200)
	c.drop = nil
	c.tick(30)
	if r.role != Leader || r.term != term {
		t.Fatalf("a returning node disrupted the leader: role=%v term %d->%d", r.role, term, r.term)
	}
}

func TestReadIndex(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	i := propose(t, r, "x")
	c.settle()
	if err := r.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if got := c.reads[7]; !got.OK || got.Index < i {
		t.Fatalf("read state %+v", got)
	}
	// A leader cut off from the quorum must not answer, whatever the others do.
	c.drop = isolate(1)
	_ = r.ReadIndex(8)
	c.settle()
	if _, answered := c.reads[8]; answered {
		t.Fatal("isolated leader confirmed a read")
	}
	c.tick(25)
	if got, answered := c.reads[8]; !answered || got.OK {
		t.Fatalf("read not aborted after losing leadership: %+v", got)
	}
}

func TestReadWaitsForFirstCommitOfTerm(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.drop = func(m Message) bool { return m.Type == MsgApp }
	r := c.elect(1)
	_ = r.ReadIndex(1)
	c.tick(2)
	if _, ok := c.reads[1]; ok {
		t.Fatal("read answered before the leader knew what was committed")
	}
	c.drop = nil
	c.tick(2)
	if !c.reads[1].OK {
		t.Fatal("read never answered")
	}
}

func TestConflictBacktracksByTerm(t *testing.T) {
	c := newCluster(t, 3, 1)
	mk := func(terms ...uint64) (es []Entry) {
		for i, tm := range terms {
			es = append(es, Entry{Index: uint64(i + 1), Term: tm})
		}
		return
	}
	long := make([]uint64, 300) // diverged: a long run of uncommitted term 2
	for i := range long {
		long[i] = 2
	}
	c.d[1] = &disk{hard: HardState{Term: 3}, entries: mk(append([]uint64{1, 1}, 3, 3)...)}
	c.d[2] = &disk{hard: HardState{Term: 3}, entries: mk(append([]uint64{1, 1}, long...)...)}
	c.d[3] = &disk{hard: HardState{Term: 3}, entries: mk(1, 1, 3, 3)}
	for _, id := range c.ids {
		c.start(id)
	}
	rejects := 0
	c.drop = func(m Message) bool {
		if m.Type == MsgAppResp && m.Reject {
			rejects++
		}
		return false
	}
	c.elect(1)
	c.tick(3)
	if !reflect.DeepEqual(c.n[2].log.entries, c.n[1].log.entries) {
		t.Fatal("logs did not converge")
	}
	if rejects > 3 {
		t.Fatalf("took %d round trips to find the divergence point", rejects)
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	c.drop = isolate(3)
	for i := range 100 {
		propose(t, r, fmt.Sprint(i))
	}
	c.settle()
	r.Compact(r.log.applied)
	c.drop = nil
	c.tick(3)
	propose(t, r, "after")
	c.tick(2) // the commit index travels with the next heartbeat
	if c.n[3].log.applied != r.log.applied || c.d[3].base.Index == 0 {
		t.Fatalf("follower at %d, leader at %d", c.n[3].log.applied, r.log.applied)
	}
}

func TestLeadershipTransfer(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	r.TransferLeadership()
	c.settle()
	if r.role == Leader || (c.n[2].role != Leader && c.n[3].role != Leader) {
		t.Fatal("leadership did not move without waiting for a timeout")
	}
}

func TestSingleNode(t *testing.T) {
	c := newCluster(t, 1, 1)
	c.tick(25)
	r := c.n[1]
	i := propose(t, r, "x")
	_ = r.ReadIndex(1)
	c.settle()
	if r.log.applied != i || !c.reads[1].OK {
		t.Fatalf("applied=%d read=%+v", r.log.applied, c.reads[1])
	}
}

func TestInvalidConfig(t *testing.T) {
	ok := Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1}
	for name, f := range map[string]func(*Config){
		"duplicate":     func(c *Config) { c.Peers = []uint64{1, 2, 2} },
		"zero id":       func(c *Config) { c.Peers = []uint64{1, 0} },
		"timing":        func(c *Config) { c.ElectionTicks = 1 },
		"applied ahead": func(c *Config) { c.Applied = 5 },
	} {
		c := ok
		f(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func FuzzDecodeMessage(f *testing.F) {
	f.Add(AppendMessage(nil, &Message{Type: MsgApp, From: 1, To: 2, Term: 3, LogIndex: 4, Entries: []Entry{{5, 3, []byte("x")}, {6, 3, nil}}}))
	f.Add(AppendMessage(nil, &Message{Type: MsgVote, From: 1, To: 2, Term: 3, Force: true}))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		m2, err := DecodeMessage(AppendMessage(nil, &m))
		if err != nil || !reflect.DeepEqual(m, m2) {
			t.Fatalf("round trip: %+v vs %+v (%v)", m, m2, err)
		}
	})
}

// commit makes the cluster settle and fails unless index i was applied.
func (c *cluster) commit(i uint64, term uint64, err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
	c.settle()
	if e := c.chosen[i]; e.Term != term {
		c.t.Fatalf("entry %d did not commit", i)
	}
}

// join starts an empty node that is not a member yet.
func (c *cluster) join(id uint64) {
	c.d[id] = &disk{}
	ids := c.ids
	c.ids = nil
	c.start(id)
	c.ids = append(ids, id)
}

func TestMembershipChange(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	c.join(4)
	c.commit(r.ProposeChange(Change{Op: AddLearner, Member: Member{ID: 4, Addr: "x"}}))
	if r.quorum() != 2 || r.conf().voter(4) {
		t.Fatal("a learner counts as a voter")
	}
	// A learner's acknowledgement must not commit anything.
	c.drop = isolate(2, 3)
	i := propose(t, r, "x")
	c.settle()
	if r.log.committed >= i {
		t.Fatal("committed by a learner")
	}
	if _, _, err := r.ProposeChange(Change{Op: Promote, Member: Member{ID: 4}}); err != nil {
		t.Fatal(err) // allowed: nodes 2 and 3 were heard from recently
	}
	if _, _, err := r.ProposeChange(Change{Op: Remove, Member: Member{ID: 2}}); err != ErrConfBusy {
		t.Fatalf("two changes at once: %v", err)
	}
	c.drop = nil
	c.tick(3)
	if !c.n[2].conf().voter(4) || r.quorum() != 3 {
		t.Fatal("not promoted everywhere")
	}
	if _, _, err := r.ProposeChange(Change{Op: Remove, Member: Member{ID: 1}}); err != ErrRemoveLeader {
		t.Fatalf("leader removing itself: %v", err)
	}
	c.commit(r.ProposeChange(Change{Op: Remove, Member: Member{ID: 2}}))
	if _, _, err := r.ProposeChange(Change{Op: AddLearner, Member: Member{ID: 2}}); err == nil {
		t.Fatal("reused the ID of a removed node")
	}
	// The removed node cannot disturb the others.
	term := r.term
	c.tick(60)
	if r.role != Leader || r.term != term {
		t.Fatal("a removed node deposed the leader")
	}
	// With node 3 silent, removing node 4 would leave no working majority.
	c.drop = isolate(3)
	for range 10 {
		r.Tick()
		c.settle()
	}
	if _, _, err := r.ProposeChange(Change{Op: Remove, Member: Member{ID: 4}}); err == nil {
		t.Fatal("removed a node the majority depends on")
	}
}

// A configuration that is overwritten must stop applying (thesis §4.1).
func TestTruncatedMembershipIsUndone(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	c.drop = isolate(1)
	if _, _, err := r.ProposeChange(Change{Op: Remove, Member: Member{ID: 3}}); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if r.quorum() != 2 || len(r.conf().Members) != 2 {
		t.Fatal("not in effect on append")
	}
	c.n[2].campaign(false, true)
	c.settle()
	c.drop = nil
	c.tick(30)
	if r.role == Leader || len(r.conf().Members) != 3 || !reflect.DeepEqual(r.voters, []uint64{1, 2, 3}) {
		t.Fatalf("still using %+v", r.conf())
	}
}

// Before a leader has committed in its own term, a configuration it does not
// know of may be in force. Changing it then could split the cluster.
func TestNoMembershipChangeBeforeFirstCommit(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.n[1]
	r.campaign(false, true)
	r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1})
	if _, _, err := r.ProposeChange(Change{Op: Remove, Member: Member{ID: 3}}); err != ErrConfBusy {
		t.Fatalf("got %v", err)
	}
}

func TestFollowerRead(t *testing.T) {
	c := newCluster(t, 3, 1)
	r := c.elect(1)
	c.tick(2)
	i := propose(t, r, "x")
	c.drop = func(m Message) bool { return m.To == 2 && m.Type == MsgApp }
	c.settle() // committed by 1 and 3; node 2 does not have it
	f := c.n[2]
	if err := f.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if rs, ok := c.reads[7]; ok {
		t.Fatalf("answered %+v before applying entry %d", rs, i)
	}
	c.drop = nil
	c.tick(3)
	if rs := c.reads[7]; !rs.OK || rs.Index < i || f.log.applied < i {
		t.Fatalf("got %+v with %d applied", rs, f.log.applied)
	}
	// An answer meant for this node before it restarted names an old point.
	if err := f.ReadIndex(8); err != nil {
		t.Fatal(err)
	}
	f.Step(Message{Type: MsgReadIndexResp, From: 1, To: 2, Term: f.term, ReadSeq: 1 << 60, Rejected: f.inc + 1, LogIndex: 1, LogTerm: 1})
	if len(f.fwd) != 1 {
		t.Fatal("accepted an answer to an earlier incarnation")
	}
	// Losing the leader fails the read instead of leaving it waiting.
	f.Step(Message{Type: MsgHeartbeat, From: 3, To: 2, Term: f.term + 1})
	c.drop = func(Message) bool { return true }
	c.pump(2)
	if rs, ok := c.reads[8]; !ok || rs.OK {
		t.Fatalf("read survived a change of leader: %+v", rs)
	}
}
