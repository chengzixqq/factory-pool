package metrics

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

func TestRegistryTextAndLiveGauges(t *testing.T) {
	r := NewRegistry()
	counter := r.Counter("fp_requests_total", "status", "ok")
	counter.Inc()
	r.Counter("fp_requests_total", "status", "ok").Add(2)
	r.Counter("escaped_total", "value", "a\"b\\c\nd").Inc()
	value := 2.0
	r.GaugeFunc("fp_inflight", func() float64 { return value })
	r.GaugeVecFunc("fp_accounts", "state", func() map[string]float64 {
		return map[string]float64{"active": value, "cooling": 1}
	})
	for _, n := range []float64{2, 5} {
		value = n
		var out bytes.Buffer
		r.WriteText(&out)
		for _, want := range []string{
			"# TYPE fp_requests_total counter\n", "fp_requests_total{status=\"ok\"} 3\n",
			"# TYPE fp_accounts gauge\n", "fp_accounts{state=\"cooling\"} 1\n",
			"escaped_total{value=\"a\\\"b\\\\c\\nd\"} 1\n",
		} {
			if !strings.Contains(out.String(), want) {
				t.Errorf("missing sample %q in %q", want, out.String())
			}
		}
		expected := "2"
		if n == 5 {
			expected = "5"
		}
		if !strings.Contains(out.String(), "fp_inflight "+expected+"\n") || !strings.Contains(out.String(), "fp_accounts{state=\"active\"} "+expected+"\n") {
			t.Fatalf("gauge callbacks were not evaluated on scrape: %q", out.String())
		}
	}
}

func TestRegistryConcurrentCountersAndScrapes(t *testing.T) {
	r := NewRegistry()
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 100 {
				r.Counter("total", "b", "two", "a", "one").Inc()
				r.GaugeFunc("live", func() float64 { return 1 })
				var out bytes.Buffer
				r.WriteText(&out)
			}
		})
	}
	wg.Wait()
	var out bytes.Buffer
	r.WriteText(&out)
	if !strings.Contains(out.String(), "total{a=\"one\",b=\"two\"} 2000\n") {
		t.Fatalf("lost increments or unstable label order: %q", out.String())
	}
	// Label order must identify the same series.
	r.Counter("total", "a", "one", "b", "two").Inc()
	out.Reset()
	r.WriteText(&out)
	if strings.Count(out.String(), "total{") != 1 || !strings.Contains(out.String(), " 2001\n") {
		t.Fatal("label order created a duplicate series")
	}
}
