package pool

import (
	"context"
	"strconv"
	"testing"
	"time"
)

func BenchmarkAcquireRelease10k(b *testing.B) {
	now := time.Unix(1_800_000_000, 0)
	o := testOptions()
	o.Now = func() time.Time { return now }
	p := New(o)
	for i := range 10_000 {
		p.Upsert(accountAt(strconv.Itoa(i), now))
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l, err := p.Acquire(ctx, "", nil)
			if err != nil {
				b.Error(err)
				return
			}
			l.Release(1)
		}
	})
}
