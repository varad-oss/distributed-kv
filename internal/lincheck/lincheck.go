// Package lincheck decides whether a history of concurrent operations on a
// versioned register is linearizable: whether each operation can be assigned
// one instant between its call and return such that running them one at a time
// in that order gives every observed result.
//
// It uses the algorithm of Wing and Gong with Lowe's memoisation, the same one
// used by Knossos and Porcupine. Keys are independent, so each is checked
// separately, which keeps the exponential worst case out of reach.
package lincheck

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// Kind is an operation type.
type Kind uint8

const (
	Read Kind = iota
	Write
	Delete
	CAS
)

// Pending is the Return time of an operation whose outcome is unknown. It may
// take effect at any later time, or never.
const Pending = math.MaxInt64

// Op is one operation. Values are unique per write; 0 means "no value".
type Op struct {
	Client       int
	Key          string
	Kind         Kind
	Arg          int64 // value written
	Expect       int64 // CAS: value required
	Out          int64 // Read: value seen
	OK           bool  // CAS: whether it succeeded
	Call, Return int64
}

func (o Op) String() string {
	ret := fmt.Sprint(o.Return)
	if o.Return == Pending {
		ret = "?"
	}
	s := fmt.Sprintf("[%d, %s] client %d ", o.Call, ret, o.Client)
	switch o.Kind {
	case Read:
		return s + fmt.Sprintf("read %s = %d", o.Key, o.Out)
	case Write:
		return s + fmt.Sprintf("write %s = %d", o.Key, o.Arg)
	case Delete:
		return s + fmt.Sprintf("delete %s", o.Key)
	}
	return s + fmt.Sprintf("cas %s: %d -> %d ok=%v", o.Key, o.Expect, o.Arg, o.OK)
}

// step runs o against the register, reporting whether its result is possible.
func step(state int64, o *Op) (int64, bool) {
	switch o.Kind {
	case Read:
		return state, state == o.Out
	case Write:
		return o.Arg, true
	case Delete:
		return 0, true
	}
	match := state == o.Expect
	if o.Return != Pending && match != o.OK {
		return state, false
	}
	if match {
		return o.Arg, true
	}
	return state, true
}

// Result is a verdict.
type Result int

const (
	Linearizable Result = iota
	Violation
	Exhausted // search budget spent without an answer
)

// Check checks a whole history. On a violation it returns the key's history.
func Check(ops []Op, budget int) (Result, string) {
	byKey := map[string][]Op{}
	for _, o := range ops {
		if o.Kind == Read && o.Return == Pending {
			continue // observed nothing, changed nothing
		}
		byKey[o.Key] = append(byKey[o.Key], o)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	worst := Linearizable
	for _, k := range keys {
		switch checkKey(byKey[k], budget) {
		case Violation:
			h := byKey[k]
			sort.Slice(h, func(i, j int) bool { return h[i].Call < h[j].Call })
			var b strings.Builder
			for _, o := range h {
				fmt.Fprintln(&b, o)
			}
			return Violation, b.String()
		case Exhausted:
			worst = Exhausted
		}
	}
	return worst, ""
}

// event is a call or return in a doubly linked list ordered by time.
type event struct {
	op         int
	ret        *event // for a call: its return
	prev, next *event
}

func (e *event) unlink() {
	e.prev.next = e.next
	if e.next != nil {
		e.next.prev = e.prev
	}
}

func (e *event) relink() {
	e.prev.next = e
	if e.next != nil {
		e.next.prev = e
	}
}

func checkKey(ops []Op, budget int) Result {
	type point struct {
		t   int64
		ret bool
		op  int
	}
	pts := make([]point, 0, 2*len(ops))
	for i, o := range ops {
		pts = append(pts, point{o.Call, false, i}, point{o.Return, true, i})
	}
	// At equal times calls come first, treating the operations as concurrent.
	sort.SliceStable(pts, func(i, j int) bool {
		if pts[i].t != pts[j].t {
			return pts[i].t < pts[j].t
		}
		return !pts[i].ret && pts[j].ret
	})
	head := &event{op: -1}
	calls := make([]*event, len(ops))
	tail := head
	for _, p := range pts {
		e := &event{op: p.op, prev: tail}
		tail.next, tail = e, e
		if p.ret {
			calls[p.op].ret = e
		} else {
			calls[p.op] = e
		}
	}

	type frame struct {
		call  *event
		state int64
	}
	var stack []frame
	state := int64(0)
	done := make([]byte, (len(ops)+7)/8)
	seen := map[string]bool{}
	memo := func() string { return string(done) + fmt.Sprint(state) }
	e := head.next
	for head.next != nil {
		if budget--; budget < 0 {
			return Exhausted
		}
		if e.ret != nil { // a call: try to linearize it here
			if next, ok := step(state, &ops[e.op]); ok {
				old := state
				done[e.op/8] ^= 1 << (e.op % 8)
				state = next
				if k := memo(); !seen[k] {
					seen[k] = true
					stack = append(stack, frame{e, old})
					e.ret.unlink()
					e.unlink()
					e = head.next
					continue
				}
				state = old
				done[e.op/8] ^= 1 << (e.op % 8)
			}
			e = e.next
			continue
		}
		// A return whose call is not linearized: undo the last choice.
		if len(stack) == 0 {
			return Violation
		}
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = f.state
		done[f.call.op/8] ^= 1 << (f.call.op % 8)
		f.call.relink()
		f.call.ret.relink()
		e = f.call.next
	}
	return Linearizable
}
