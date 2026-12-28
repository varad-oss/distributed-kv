package replica

import (
	"errors"
	"testing"

	"github.com/varad-oss/distributed-kv/internal/kv"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/vfs"
)

type sink struct{ sent []raft.Message }

func (s *sink) Send(m raft.Message) { s.sent = append(s.sent, m) }
func (s *sink) SendSnapshot(m raft.Message, snap *lsm.Snapshot, done func(bool)) {
	snap.Close()
	s.sent = append(s.sent, m)
}
func (s *sink) SetMembers(*raft.Membership) {}
func (s *sink) last(t raft.MsgType) *raft.Message {
	for i := len(s.sent) - 1; i >= 0; i-- {
		if s.sent[i].Type == t {
			return &s.sent[i]
		}
	}
	return nil
}

func open(t *testing.T, fs vfs.FS, peers int) (*Core, *sink) {
	t.Helper()
	s := &sink{}
	cfg := Config{ID: 1, FS: fs, Dir: "n", Store: lsm.Options{Inline: true}}
	for i := 1; i <= peers; i++ {
		cfg.Members = append(cfg.Members, raft.Member{ID: uint64(i)})
	}
	c, err := Open(cfg, s)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func process(t *testing.T, c *Core) {
	t.Helper()
	if err := c.Process(); err != nil {
		t.Fatal(err)
	}
}

// Forgetting a vote across a restart lets one node vote for two candidates.
func TestVoteSurvivesRestart(t *testing.T) {
	fs := vfs.NewMemFS()
	c, s := open(t, fs, 3)
	c.Step(raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 5})
	process(t, c)
	if m := s.last(raft.MsgVoteResp); m == nil || m.Reject {
		t.Fatalf("first vote: %+v", m)
	}
	c, s = open(t, fs, 3)
	c.Step(raft.Message{Type: raft.MsgVote, From: 3, To: 1, Term: 5})
	process(t, c)
	if m := s.last(raft.MsgVoteResp); m == nil || !m.Reject {
		t.Fatalf("voted twice in term 5: %+v", m)
	}
}

// lead makes node 1 of five leader of the given term.
func lead(t *testing.T, c *Core, term uint64) {
	t.Helper()
	for c.Status().Role != raft.PreCandidate {
		c.Tick()
	}
	for _, p := range []uint64{2, 3} {
		c.Step(raft.Message{Type: raft.MsgPreVoteResp, From: p, To: 1, Term: term})
	}
	for _, p := range []uint64{2, 3} {
		c.Step(raft.Message{Type: raft.MsgVoteResp, From: p, To: 1, Term: term})
	}
	if st := c.Status(); st.Role != raft.Leader || st.Term != term {
		t.Fatalf("not leading term %d: %+v", term, st)
	}
	process(t, c)
}

// A proposal truncated from this node's log may still be held by others, one
// of which can become leader and commit it. Reporting it as certainly lost
// would make a client's retry execute it twice.
func TestTruncatedProposalHasUnknownOutcome(t *testing.T) {
	c, _ := open(t, vfs.NewMemFS(), 5)
	lead(t, c, 1) // no-op at 1
	var got error
	calls := 0
	c.Propose((&kv.Command{Op: kv.OpPut, Key: []byte("k")}).Encode(), func(_ kv.Result, err error) { got = err; calls++ })
	process(t, c) // at index 2, sent to every peer

	// Node 4 leads term 2 without that entry and overwrites our tail.
	c.Step(raft.Message{Type: raft.MsgApp, From: 4, To: 1, Term: 2, Entries: []raft.Entry{{Index: 1, Term: 2}}})
	process(t, c)
	lead(t, c, 3) // its no-op takes index 2
	c.Propose((&kv.Command{Op: kv.OpPut, Key: []byte("x")}).Encode(), func(kv.Result, error) {})
	for _, p := range []uint64{2, 3} {
		c.Step(raft.Message{Type: raft.MsgAppResp, From: p, To: 1, Term: 3, LogIndex: 2})
	}
	process(t, c)
	if calls != 1 {
		t.Fatalf("callback ran %d times", calls)
	}
	// Here index 2 was committed with another entry, so the loss is certain.
	if !errors.Is(got, ErrLost) {
		t.Fatalf("committed over: got %v, want ErrLost", got)
	}

	// Now the slot is reused while the new entry is still uncommitted: two
	// proposals, of which the no-op replaces the first and a new proposal the
	// second.
	c, _ = open(t, vfs.NewMemFS(), 5)
	lead(t, c, 1)
	got, calls = nil, 0
	c.Propose((&kv.Command{Op: kv.OpPut, Key: []byte("j")}).Encode(), func(kv.Result, error) {})
	c.Propose((&kv.Command{Op: kv.OpPut, Key: []byte("k")}).Encode(), func(_ kv.Result, err error) { got = err; calls++ })
	process(t, c)
	c.Step(raft.Message{Type: raft.MsgApp, From: 4, To: 1, Term: 2, Entries: []raft.Entry{{Index: 1, Term: 2}}})
	process(t, c)
	lead(t, c, 3)
	c.Propose((&kv.Command{Op: kv.OpPut, Key: []byte("x")}).Encode(), func(kv.Result, error) {})
	if calls != 1 || !errors.Is(got, ErrUnknown) {
		t.Fatalf("slot reused: %d calls, got %v, want ErrUnknown", calls, got)
	}
}

func TestStoreBehindLogIsRefused(t *testing.T) {
	fs := vfs.NewMemFS()
	c, _ := open(t, fs, 1)
	for c.Status().Role != raft.Leader {
		c.Tick()
	}
	for i := 0; i < 50; i++ {
		c.Propose((&kv.Command{Op: kv.OpPut, Key: []byte("k")}).Encode(), func(_ kv.Result, err error) {
			if err != nil {
				t.Error(err)
			}
		})
		process(t, c)
	}
	if err := c.db.Flush(); err != nil {
		t.Fatal(err)
	}
	c.cfg.RetainEntries = 1
	c.cfg.SegmentSize = 1
	process(t, c)
	if c.first < 10 {
		t.Fatalf("log not compacted: first=%d", c.first)
	}
	// Force the new base to disk, then lose the store.
	if err := c.log.Reset(struct{ Index, Term uint64 }{c.first - 1, 1}); err != nil {
		t.Fatal(err)
	}
	names, _ := fs.List("n/store")
	for _, n := range names {
		_ = fs.Remove("n/store/" + n)
	}
	if _, err := Open(c.cfg, &sink{}); err == nil {
		t.Fatal("opened with committed state missing")
	}
}

// Large values must not make the retained log or the queue of uncommitted
// proposals grow without bound.
func TestMemoryIsBoundedByBytes(t *testing.T) {
	c, _ := open(t, vfs.NewMemFS(), 1)
	c.cfg.RetainBytes, c.cfg.MaxPendingBytes = 1<<20, 1<<20
	for c.Status().Role != raft.Leader {
		c.Tick()
	}
	process(t, c)
	big := (&kv.Command{Op: kv.OpPut, Key: []byte("k"), Value: make([]byte, 100<<10)}).Encode()
	peak := 0
	for range 400 {
		c.Propose(big, func(_ kv.Result, err error) {
			if err != nil {
				t.Error(err)
			}
		})
		process(t, c)
		peak = max(peak, c.raft.LogBytes())
	}
	// The part not yet flushed from the 16 MB memtable has to stay.
	if peak > 20<<20 {
		t.Fatalf("the log grew to %d bytes", peak)
	}
	refused := 0
	for range 50 {
		c.Propose(big, func(_ kv.Result, err error) {
			if errors.Is(err, ErrOverloaded) {
				refused++
			}
		})
	}
	if refused != 40 {
		t.Fatalf("%d of 50 proposals refused, want 40", refused)
	}
	process(t, c)
	if c.pending != 0 {
		t.Fatalf("%d bytes still counted as pending", c.pending)
	}
}
