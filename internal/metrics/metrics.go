// Package metrics is a minimal registry that renders the Prometheus text
// format, enough to avoid a dependency.
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Registry holds metrics in registration order.
type Registry struct {
	mu    sync.Mutex
	items []func(io.Writer)
}

// Counter is a monotonically increasing count.
type Counter struct{ v atomic.Uint64 }

func (c *Counter) Add(n uint64) { c.v.Add(n) }
func (c *Counter) Inc()         { c.v.Add(1) }

func (r *Registry) add(f func(io.Writer)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, f)
}

func header(w io.Writer, name, help, typ string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

// CounterVec registers one counter per value of a label.
func (r *Registry) CounterVec(name, help, label string, values ...string) map[string]*Counter {
	m := make(map[string]*Counter, len(values))
	for _, v := range values {
		m[v] = &Counter{}
	}
	sort.Strings(values)
	r.add(func(w io.Writer) {
		header(w, name, help, "counter")
		for _, v := range values {
			fmt.Fprintf(w, "%s{%s=%q} %d\n", name, label, v, m[v].v.Load())
		}
	})
	return m
}

// Func registers a metric read at scrape time. typ is "gauge" or "counter".
func (r *Registry) Func(name, help, typ string, f func() float64) {
	r.add(func(w io.Writer) { header(w, name, help, typ); fmt.Fprintf(w, "%s %g\n", name, f()) })
}

// Histogram counts observations in exponential buckets.
type Histogram struct {
	bounds []float64
	counts []atomic.Uint64
	sum    atomic.Uint64 // float64 bits
}

func (h *Histogram) Observe(v float64) {
	h.counts[sort.SearchFloat64s(h.bounds, v)].Add(1)
	for {
		old := h.sum.Load()
		if h.sum.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// Since observes the seconds elapsed from start.
func (h *Histogram) Since(start time.Time) { h.Observe(time.Since(start).Seconds()) }

// Histogram registers a histogram with n buckets doubling from start. label is
// either empty or a rendered pair such as `op="get"`.
func (r *Registry) Histogram(name, help, label string, start float64, n int) *Histogram {
	h := &Histogram{counts: make([]atomic.Uint64, n+1)}
	for i := 0; i < n; i++ {
		h.bounds = append(h.bounds, start*math.Pow(2, float64(i)))
	}
	r.add(func(w io.Writer) {
		if help != "" {
			header(w, name, help, "histogram")
		}
		sep, braces := "", ""
		if label != "" {
			sep, braces = label+",", "{"+label+"}"
		}
		var total uint64
		var b strings.Builder
		for i, ub := range h.bounds {
			total += h.counts[i].Load()
			fmt.Fprintf(&b, "%s_bucket{%sle=\"%g\"} %d\n", name, sep, ub, total)
		}
		total += h.counts[n].Load()
		fmt.Fprintf(&b, "%s_bucket{%sle=\"+Inf\"} %d\n%s_sum%s %g\n%s_count%s %d\n",
			name, sep, total, name, braces, math.Float64frombits(h.sum.Load()), name, braces, total)
		io.WriteString(w, b.String())
	})
	return h
}

// Write renders every metric.
func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range r.items {
		f(w)
	}
}
