package replica

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/varad-oss/distributed-kv/internal/kv"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/raft"
)

// maxBatch bounds how many queued inputs are handled between two calls to
// Process.
const maxBatch = 4096

// Node runs a Core on its own goroutine with a real clock. Its methods are
// safe for concurrent use.
type Node struct {
	core   *Core
	in     chan func()
	saves  chan func() // log writes, run one at a time by their own goroutine
	saved  chan func() // their completions
	stop   chan struct{}
	done   chan struct{}
	once   sync.Once
	status atomic.Pointer[raft.Status]
	err    error // set before done is closed
}

// Start opens a replica and begins participating in the cluster.
func Start(cfg Config, tick time.Duration, net Transport) (*Node, error) {
	core, err := Open(cfg, net)
	if err != nil {
		return nil, err
	}
	n := &Node{core: core, in: make(chan func(), maxBatch), saves: make(chan func(), 1), saved: make(chan func(), 1), stop: make(chan struct{}), done: make(chan struct{})}
	core.snapshotSent = func(to uint64, ok bool) {
		n.post(func() { core.ReportSnapshot(to, ok) })
	}
	core.SetAsyncSave(func(save func() error, done func(error)) {
		n.saves <- func() { err := save(); n.saved <- func() { done(err) } }
	})
	go func() {
		for save := range n.saves {
			save()
		}
	}()
	n.publish()
	go n.run(tick)
	return n, nil
}

func (n *Node) publish() { st := n.core.Status(); n.status.Store(&st) }

func (n *Node) run(tick time.Duration) {
	defer close(n.done)
	t := time.NewTicker(tick)
	defer t.Stop()
	defer func() {
		if n.core.saving {
			(<-n.saved)() // the log is in use until this arrives
		}
		close(n.saves)
		n.core.Close()
	}()
	for n.err == nil {
		select {
		case fn := <-n.saved:
			fn()
		case fn := <-n.in:
			fn()
		case <-t.C:
			// A Ticker drops ticks nobody received, so a stalled loop sees one
			// late tick rather than a burst that would look like a timeout.
			n.core.Tick()
		case <-n.stop:
			return
		}
	drain:
		for i := 1; i < maxBatch; i++ {
			select {
			case fn := <-n.in:
				fn()
			default:
				break drain
			}
		}
		n.err = n.core.Process()
		n.publish()
	}
}

// post queues fn for the node's goroutine, blocking while the queue is full.
func (n *Node) post(fn func()) bool {
	select {
	case n.in <- fn:
		return true
	case <-n.done:
		return false
	}
}

// Step delivers a message from a peer.
func (n *Node) Step(m raft.Message) { n.post(func() { n.core.Step(m) }) }

// StepSnapshot stages a snapshot stream and delivers its message. Staging
// happens on the caller's goroutine, so a large transfer does not hold up Raft.
func (n *Node) StepSnapshot(m raft.Message, r io.Reader) error {
	in, err := n.core.DB().Stage(r)
	if err != nil {
		return err
	}
	res := make(chan error, 1)
	if !n.post(func() {
		res <- n.core.StepSnapshot(m, in) // an error also resurfaces from Process
	}) {
		in.Abort()
		return ErrUnknown
	}
	select {
	case err := <-res:
		return err
	case <-n.done:
		return ErrUnknown
	}
}

// Propose replicates a command and waits for its result.
func (n *Node) Propose(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	type reply struct {
		res kv.Result
		err error
	}
	ch := make(chan reply, 1)
	data := cmd.Encode()
	if !n.post(func() { n.core.Propose(data, func(r kv.Result, err error) { ch <- reply{r, err} }) }) {
		return kv.Result{}, ErrNotLeader
	}
	select {
	case r := <-ch:
		return r.res, r.err
	case <-ctx.Done():
		return kv.Result{}, errors.Join(ErrUnknown, ctx.Err())
	case <-n.done:
		select { // Close answers everything pending; prefer that answer
		case r := <-ch:
			return r.res, r.err
		default:
			return kv.Result{}, ErrUnknown
		}
	}
}

// ChangeMembership adds or removes a node and waits until that is committed.
func (n *Node) ChangeMembership(ctx context.Context, ch raft.Change) error {
	res := make(chan error, 1)
	if !n.post(func() { n.core.ChangeMembership(ch, func(_ kv.Result, err error) { res <- err }) }) {
		return ErrNotLeader
	}
	select {
	case err := <-res:
		return err
	case <-ctx.Done():
		return errors.Join(ErrUnknown, ctx.Err())
	case <-n.done:
		return ErrUnknown
	}
}

// Snapshot returns a view containing every write that completed before the
// call. Reading from it is linearizable. The caller must close it.
func (n *Node) Snapshot(ctx context.Context) (*lsm.Snapshot, error) {
	ch := make(chan error, 1)
	if !n.post(func() { n.core.ReadBarrier(func(err error) { ch <- err }) }) {
		return nil, ErrNotLeader
	}
	select {
	case err := <-ch:
		if err != nil {
			return nil, err
		}
		return n.core.DB().Snapshot(), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.done:
		return nil, ErrNotLeader
	}
}

// LocalSnapshot returns this replica's current state, which may be stale.
func (n *Node) LocalSnapshot() *lsm.Snapshot { return n.core.DB().Snapshot() }

// Status returns recently published Raft state without blocking.
func (n *Node) Status() raft.Status { return *n.status.Load() }

// StoreStats returns storage statistics.
func (n *Node) StoreStats() lsm.Stats { return n.core.DB().Stats() }

// TransferLeadership asks another replica to take over and waits until this
// one is no longer leader or ctx ends.
func (n *Node) TransferLeadership(ctx context.Context) {
	n.post(func() { n.core.TransferLeadership() })
	for n.Status().Role == raft.Leader {
		select {
		case <-ctx.Done():
			return
		case <-n.done:
			return
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// Done is closed when the node stops. Err then says why, nil if asked to.
func (n *Node) Done() <-chan struct{} { return n.done }
func (n *Node) Err() error            { <-n.done; return n.err }

// Stop shuts the node down and waits for it.
func (n *Node) Stop() {
	n.once.Do(func() { close(n.stop) })
	<-n.done
}
