package ratelimit

import (
	"context"
	"sync"
	"time"
)

// TokenBucket implements a thread-safe token bucket limiter.
// rate: tokens per second (float64)
// burst: maximum number of tokens that can be accumulated
type TokenBucket struct {
	mu     sync.Mutex
	rate   float64   // tokens per second
	burst  float64   // maximum burst size
	tokens float64   // current number of tokens
	last   time.Time // last refill timestamp
}

// NewTokenBucket creates a new limiter.
// rate = tokens/sec, burst = maximum tokens (>= 1)
func NewTokenBucket(rate, burst float64) *TokenBucket {
	if rate <= 0 {
		panic("rate must be positive")
	}
	if burst <= 0 {
		panic("burst must be at least 1")
	}
	tb := &TokenBucket{
		rate:   rate,
		burst:  burst,
		tokens: burst, // start full
		last:   time.Now(),
	}
	return tb
}

// refill updates the token count based on elapsed time. Must be called with mu locked.
func (tb *TokenBucket) refill(now time.Time) {
	elapsed := now.Sub(tb.last).Seconds()
	if elapsed <= 0 {
		return
	}

	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.burst {
		tb.tokens = tb.burst
	}
	tb.last = now
}

// Allow tries to consume n tokens immediately. Returns true if allowed.
func (tb *TokenBucket) Allow(n int) bool {
	if n <= 0 {
		return true // non-positive requests are always allowed
	}
	want := float64(n)
	now := time.Now()

	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill(now)
	if tb.tokens >= want {
		tb.tokens -= want
		return true
	}
	return false
}

// Wait blocks until n tokens are available and consumes them, or until ctx is done.
// Returns nil if successful, or ctx.Err().
func (tb *TokenBucket) Wait(ctx context.Context, n int) error {
	if n <= 0 {
		return nil
	}

	want := float64(n)

	for {
		now := time.Now()

		tb.mu.Lock()
		tb.refill(now)
		if tb.tokens >= want {
			tb.tokens -= want
			tb.mu.Unlock()
			return nil
		}

		// Tokens insufficient: compute how long until available
		needed := want - tb.tokens
		// time needed in seconds = remaining / rate
		// rate guaranteed > 0
		waitSec := needed / tb.rate
		// Update last to now so future refill calculations are correct
		// But we won't change tokens now (they'll be refilled after sleeping)
		tb.mu.Unlock()
		// Wait either for required duration or context done
		waitDur := time.Duration(waitSec * 1e9) // convert to nanoseconds
		if waitDur < time.Millisecond {
			waitDur = time.Millisecond // minimum wait to avoid busy loop
		}

		select {
		case <-time.After(waitDur):
			// loop to try again
			continue
		case <-ctx.Done():
			return ctx.Err()
		}

	}
}

// SetRate changes the token generation rate at runtime.
// NOTE: this does not create or destroy tokens, it recalculates from current state.
// New rate must be > 0.
func (tb *TokenBucket) SetRate(rate float64) {
	if rate <= 0 {
		return
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := time.Now()
	tb.refill(now)
	tb.rate = rate
}

// SetBurst changes burst capacity; tokens may be capped by the new burst.
func (tb *TokenBucket) SetBurst(burst float64) {
	if burst <= 0 {
		return
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := time.Now()
	tb.refill(now)
	tb.burst = burst
	if tb.tokens > burst {
		tb.tokens = burst
	}
}

// Snapshot returns current tokens, rate, burst for observability.
func (tb *TokenBucket) Snapshot() (tokens, rate, burst float64) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := time.Now()
	tb.refill(now)
	return tb.tokens, tb.rate, tb.burst
}
