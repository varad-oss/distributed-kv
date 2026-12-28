package lincheck

import (
	"math/rand/v2"
	"sort"
	"testing"
)

func w(v, c, r int64) Op { return Op{Key: "k", Kind: Write, Arg: v, Call: c, Return: r} }
func r(v, c, r int64) Op { return Op{Key: "k", Kind: Read, Out: v, Call: c, Return: r} }
func cas(e, v int64, ok bool, c, r int64) Op {
	return Op{Key: "k", Kind: CAS, Expect: e, Arg: v, OK: ok, Call: c, Return: r}
}

func TestKnownHistories(t *testing.T) {
	for name, tc := range map[string]struct {
		ops  []Op
		want Result
	}{
		"sequential":                 {[]Op{w(1, 0, 1), r(1, 2, 3)}, Linearizable},
		"stale read":                 {[]Op{w(1, 0, 1), w(2, 2, 3), r(1, 4, 5)}, Violation},
		"concurrent write, either":   {[]Op{w(1, 0, 1), w(2, 2, 9), r(1, 3, 4), r(2, 5, 6)}, Linearizable},
		"reads go backwards":         {[]Op{w(1, 0, 1), w(2, 2, 9), r(2, 3, 4), r(1, 5, 6)}, Violation},
		"lost write":                 {[]Op{w(1, 0, 1), r(0, 2, 3)}, Violation},
		"unknown write seen":         {[]Op{w(1, 0, Pending), r(0, 1, 2), r(1, 3, 4)}, Linearizable},
		"unknown write unseen":       {[]Op{w(1, 0, Pending), r(0, 1, 2)}, Linearizable},
		"unknown write undone":       {[]Op{w(1, 0, Pending), r(1, 1, 2), r(0, 3, 4)}, Violation},
		"two cas both win":           {[]Op{w(1, 0, 1), cas(1, 2, true, 2, 9), cas(1, 3, true, 2, 9)}, Violation},
		"cas applied twice":          {[]Op{cas(0, 1, true, 0, 1), cas(0, 2, true, 2, 3)}, Violation},
		"cas fails though it should": {[]Op{w(1, 0, 1), cas(1, 2, false, 2, 3)}, Violation},
		"delete then read":           {[]Op{w(1, 0, 1), {Key: "k", Kind: Delete, Call: 2, Return: 3}, r(0, 4, 5)}, Linearizable},
	} {
		if got, _ := Check(tc.ops, 1e6); got != tc.want {
			t.Errorf("%s: got %v, want %v", name, got, tc.want)
		}
	}
}

// brute tries every order, for comparison on tiny histories.
func brute(ops []Op, state int64, used int) bool {
	if used == 1<<len(ops)-1 {
		return true
	}
	limit := int64(Pending)
	for i := range ops {
		if used>>i&1 == 0 {
			limit = min(limit, ops[i].Return)
		}
	}
	for i := range ops {
		if used>>i&1 == 0 && ops[i].Call <= limit {
			if s, ok := step(state, &ops[i]); ok && brute(ops, s, used|1<<i) {
				return true
			}
		}
	}
	return false
}

func TestAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	counts := map[bool]int{}
	for i := 0; i < 50000; i++ {
		var ops []Op
		times := rng.Perm(100)
		for j := 0; j < 1+rng.IntN(6); j++ {
			a, b := int64(times[2*j]), int64(times[2*j+1])
			o := Op{Key: "k", Kind: Kind(rng.IntN(4)), Call: min(a, b), Return: max(a, b), OK: rng.IntN(2) == 0,
				Arg: rng.Int64N(3) + 1, Expect: rng.Int64N(4), Out: rng.Int64N(4)}
			if o.Kind != Read && rng.IntN(6) == 0 {
				o.Return = Pending
			}
			ops = append(ops, o)
		}
		sort.Slice(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
		want := brute(ops, 0, 0)
		counts[want]++
		if got, _ := Check(ops, 1e7); (got == Linearizable) != want {
			t.Fatalf("got %v, brute force says %v:\n%v", got, want, ops)
		}
	}
	if counts[true] < 1000 || counts[false] < 1000 {
		t.Fatalf("unbalanced sample: %v", counts)
	}
}
