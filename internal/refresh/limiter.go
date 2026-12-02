package refresh

import (
	"math"
	"sync"
	"time"
)

// Each upstream attempt, including an uncertain retry, consumes one token.
type tokenBucket struct {
	mu                     sync.Mutex
	rate, capacity, tokens float64
	last                   time.Time
	now                    func() time.Time
}

func (b *tokenBucket) wait(stop <-chan struct{}) bool {
	for {
		b.mu.Lock()
		now := b.now()
		if now.After(b.last) {
			b.tokens = min(b.capacity, b.tokens+now.Sub(b.last).Seconds()*b.rate)
			b.last = now
		}
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return true
		}
		delay := time.Duration(math.Ceil((1 - b.tokens) / b.rate * float64(time.Second)))
		b.mu.Unlock()
		timer := time.NewTimer(max(delay, time.Nanosecond))
		select {
		case <-stop:
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}
