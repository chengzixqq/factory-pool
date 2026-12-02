// Package metrics exports a small, concurrency-safe Prometheus text registry.
package metrics

import (
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

type Counter struct{ bits atomic.Uint64 }

func (c *Counter) Inc() { c.Add(1) }
func (c *Counter) Add(n float64) {
	if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
		return
	}
	for {
		old := c.bits.Load()
		if c.bits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+n)) {
			return
		}
	}
}

type gauge struct {
	scalar func() float64
	label  string
	vector func() map[string]float64
}

type Registry struct {
	mu       sync.Mutex
	counters map[string]map[string]*Counter
	gauges   map[string]gauge
}

func NewRegistry() *Registry {
	return &Registry{counters: make(map[string]map[string]*Counter), gauges: make(map[string]gauge)}
}

// Counter labels are alternating key and value strings. Label order does not
// affect series identity. Names and label keys are supplied by application code.
func (r *Registry) Counter(name string, labels ...string) *Counter {
	if len(labels)%2 != 0 {
		panic("metrics: labels must be key/value pairs")
	}
	pairs := make([]string, 0, len(labels)/2)
	for i := 0; i < len(labels); i += 2 {
		pairs = append(pairs, labels[i]+"="+quoteLabel(labels[i+1]))
	}
	sort.Strings(pairs)
	suffix := ""
	if len(pairs) > 0 {
		suffix = "{" + strings.Join(pairs, ",") + "}"
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	series := r.counters[name]
	if series == nil {
		series = make(map[string]*Counter)
		r.counters[name] = series
	}
	c := series[suffix]
	if c == nil {
		c = &Counter{}
		series[suffix] = c
	}
	return c
}

func (r *Registry) GaugeFunc(name string, f func() float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = gauge{scalar: f}
}

func (r *Registry) GaugeVecFunc(name, labelKey string, f func() map[string]float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = gauge{label: labelKey, vector: f}
}

func quoteLabel(value string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(value) + `"`
}

func (r *Registry) WriteText(w io.Writer) {
	type sample struct {
		name  string
		value float64
	}
	var samples []sample
	types := make(map[string]string)
	gauges := make(map[string]gauge)
	r.mu.Lock()
	for name, series := range r.counters {
		types[name] = "counter"
		for suffix, counter := range series {
			samples = append(samples, sample{name + suffix, math.Float64frombits(counter.bits.Load())})
		}
	}
	for name, f := range r.gauges {
		gauges[name] = f
		types[name] = "gauge"
	}
	r.mu.Unlock()
	// Evaluate callbacks outside the lock so they may inspect other components
	// or update a counter without holding the registry mutex during a scrape.
	for name, f := range gauges {
		if f.scalar != nil {
			samples = append(samples, sample{name, f.scalar()})
		}
		if f.vector != nil {
			for label, value := range f.vector() {
				samples = append(samples, sample{name + "{" + f.label + "=" + quoteLabel(label) + "}", value})
			}
		}
	}
	names := make([]string, 0, len(types))
	for name := range types {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		_, _ = fmt.Fprintf(w, "# TYPE %s %s\n", name, types[name])
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i].name < samples[j].name })
	for _, s := range samples {
		_, _ = fmt.Fprintf(w, "%s %s\n", s.name, strconv.FormatFloat(s.value, 'g', -1, 64))
	}
}
