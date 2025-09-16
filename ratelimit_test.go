package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"rate-limiter-go/ratelimit"
)

func TestTokenBucketConcurrentAllow(t *testing.T) {
	rate := 100.0 // tokens/sec
	burst := 50.0 // smaller burst to focus on rate limiting
	tb := ratelimit.NewTokenBucket(rate, burst)

	// Test duration
	duration := 2 * time.Second
	workers := 50

	var allowed int64
	var denied int64
	var wg sync.WaitGroup

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	// Start workers calling Allow()
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(workerID int) {
			defer wg.Done()

			for {
				select {
				case <-ctx.Done():
					return
				default:
					if tb.Allow(1) {
						atomic.AddInt64(&allowed, 1)
					} else {
						atomic.AddInt64(&denied, 1)
					}
					// Small sleep to avoid busy loop
					time.Sleep(time.Microsecond * 100)
				}
			}
		}(i)
	}

	wg.Wait()

	allowedCount := atomic.LoadInt64(&allowed)
	deniedCount := atomic.LoadInt64(&denied)

	expectedMin := int64(rate * duration.Seconds() * 0.9)            // 90% tolerance
	expectedMax := int64(rate*duration.Seconds()*1.1) + int64(burst) // 110% + burst

	t.Logf("Duration: %v, Workers: %d", duration, workers)
	t.Logf("Allowed: %d, Denied: %d, Total attempts: %d", allowedCount, deniedCount, allowedCount+deniedCount)
	t.Logf("Expected range: %d - %d", expectedMin, expectedMax)

	if allowedCount < expectedMin {
		t.Errorf("Too few requests allowed: got %d, expected at least %d", allowedCount, expectedMin)
	}
	if allowedCount > expectedMax {
		t.Errorf("Too many requests allowed: got %d, expected at most %d", allowedCount, expectedMax)
	}
}

func TestTokenBucketConcurrentWait(t *testing.T) {
	rate := 50.0  // tokens/sec
	burst := 25.0 // smaller burst
	tb := ratelimit.NewTokenBucket(rate, burst)

	// Consume initial burst to test steady state
	for i := 0; i < int(burst); i++ {
		tb.Allow(1)
	}

	duration := 3 * time.Second
	workers := 30

	var completed int64
	var timeouts int64
	var wg sync.WaitGroup

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	start := time.Now()

	// Start workers calling Wait()
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(workerID int) {
			defer wg.Done()

			for {
				// Create a context with shorter timeout for individual waits
				waitCtx, waitCancel := context.WithTimeout(ctx, time.Millisecond*100)

				if err := tb.Wait(waitCtx, 1); err != nil {
					waitCancel()
					if ctx.Err() != nil {
						// Main context cancelled, test is done
						return
					}
					// Individual wait timed out
					atomic.AddInt64(&timeouts, 1)
					continue
				}
				waitCancel()

				atomic.AddInt64(&completed, 1)

				// Check if main test duration is exceeded
				if time.Since(start) >= duration {
					return
				}
			}
		}(i)
	}

	wg.Wait()

	completedCount := atomic.LoadInt64(&completed)
	timeoutCount := atomic.LoadInt64(&timeouts)
	actualDuration := time.Since(start)

	expectedMin := int64(rate * actualDuration.Seconds() * 0.8) // 80% tolerance for Wait()
	expectedMax := int64(rate * actualDuration.Seconds() * 1.2)

	t.Logf("Duration: %v, Workers: %d", actualDuration, workers)
	t.Logf("Completed: %d, Timeouts: %d", completedCount, timeoutCount)
	t.Logf("Expected range: %d - %d", expectedMin, expectedMax)

	if completedCount < expectedMin {
		t.Errorf("Too few requests completed: got %d, expected at least %d", completedCount, expectedMin)
	}
	if completedCount > expectedMax {
		t.Errorf("Too many requests completed: got %d, expected at most %d", completedCount, expectedMax)
	}
}

func TestTokenBucketMixedConcurrent(t *testing.T) {
	rate := 80.0
	burst := 40.0
	tb := ratelimit.NewTokenBucket(rate, burst)

	duration := 2 * time.Second
	allowWorkers := 25
	waitWorkers := 25

	var allowSuccess int64
	var allowFailure int64
	var waitSuccess int64
	var waitTimeout int64
	var wg sync.WaitGroup

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	// Start Allow() workers
	wg.Add(allowWorkers)
	for i := 0; i < allowWorkers; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					if tb.Allow(1) {
						atomic.AddInt64(&allowSuccess, 1)
					} else {
						atomic.AddInt64(&allowFailure, 1)
					}
					time.Sleep(time.Microsecond * 50)
				}
			}
		}()
	}

	// Start Wait() workers
	wg.Add(waitWorkers)
	for i := 0; i < waitWorkers; i++ {
		go func() {
			defer wg.Done()
			for {
				waitCtx, waitCancel := context.WithTimeout(ctx, time.Millisecond*50)

				if err := tb.Wait(waitCtx, 1); err != nil {
					waitCancel()
					if ctx.Err() != nil {
						return
					}
					atomic.AddInt64(&waitTimeout, 1)
					continue
				}
				waitCancel()
				atomic.AddInt64(&waitSuccess, 1)
			}
		}()
	}

	wg.Wait()

	totalSuccess := atomic.LoadInt64(&allowSuccess) + atomic.LoadInt64(&waitSuccess)
	totalFailure := atomic.LoadInt64(&allowFailure) + atomic.LoadInt64(&waitTimeout)

	expectedMin := int64(rate * duration.Seconds() * 0.8)
	expectedMax := int64(rate*duration.Seconds()*1.2) + int64(burst)

	t.Logf("Duration: %v, Allow workers: %d, Wait workers: %d", duration, allowWorkers, waitWorkers)
	t.Logf("Allow - Success: %d, Failure: %d", atomic.LoadInt64(&allowSuccess), atomic.LoadInt64(&allowFailure))
	t.Logf("Wait - Success: %d, Timeout: %d", atomic.LoadInt64(&waitSuccess), atomic.LoadInt64(&waitTimeout))
	t.Logf("Total Success: %d, Total Failure: %d", totalSuccess, totalFailure)
	t.Logf("Expected range: %d - %d", expectedMin, expectedMax)

	if totalSuccess < expectedMin {
		t.Errorf("Too few total successes: got %d, expected at least %d", totalSuccess, expectedMin)
	}
	if totalSuccess > expectedMax {
		t.Errorf("Too many total successes: got %d, expected at most %d", totalSuccess, expectedMax)
	}
}

func TestTokenBucketHighConcurrency(t *testing.T) {
	rate := 200.0
	burst := 100.0
	tb := ratelimit.NewTokenBucket(rate, burst)

	duration := 1 * time.Second
	workers := 100

	var allowed int64
	var wg sync.WaitGroup

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	start := time.Now()

	// High concurrency test
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(workerID int) {
			defer wg.Done()

			localCount := 0
			for {
				select {
				case <-ctx.Done():
					atomic.AddInt64(&allowed, int64(localCount))
					return
				default:
					if tb.Allow(1) {
						localCount++
					}
					// Minimal sleep to create realistic load
					if localCount%10 == 0 {
						time.Sleep(time.Microsecond)
					}
				}
			}
		}(i)
	}

	wg.Wait()

	elapsed := time.Since(start)
	allowedCount := atomic.LoadInt64(&allowed)

	// More relaxed bounds for high concurrency
	expectedMin := int64(rate * elapsed.Seconds() * 0.7)
	expectedMax := int64(rate*elapsed.Seconds()*1.3) + int64(burst)

	t.Logf("High concurrency test - Duration: %v, Workers: %d", elapsed, workers)
	t.Logf("Allowed: %d", allowedCount)
	t.Logf("Expected range: %d - %d", expectedMin, expectedMax)
	t.Logf("Actual rate: %.2f tokens/sec", float64(allowedCount)/elapsed.Seconds())

	if allowedCount < expectedMin {
		t.Errorf("Too few requests allowed: got %d, expected at least %d", allowedCount, expectedMin)
	}
	if allowedCount > expectedMax {
		t.Errorf("Too many requests allowed: got %d, expected at most %d", allowedCount, expectedMax)
	}
}

func TestTokenBucketBurstBehavior(t *testing.T) {
	rate := 10.0  // Very low rate
	burst := 50.0 // High burst
	tb := ratelimit.NewTokenBucket(rate, burst)

	// Test that we can consume the full burst quickly
	var consumed int64
	workers := 20
	var wg sync.WaitGroup

	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ { // Each worker tries 10 times
				if tb.Allow(1) {
					atomic.AddInt64(&consumed, 1)
				}
			}
		}()
	}

	wg.Wait()

	consumedCount := atomic.LoadInt64(&consumed)

	// Should be able to consume close to burst amount immediately
	if consumedCount < int64(burst*0.8) {
		t.Errorf("Burst not working properly: consumed %d, expected at least %d", consumedCount, int64(burst*0.8))
	}
	if consumedCount > int64(burst*1.1) {
		t.Errorf("Consumed more than burst: consumed %d, expected at most %d", consumedCount, int64(burst*1.1))
	}

	t.Logf("Burst test - Consumed: %d out of burst capacity: %.0f", consumedCount, burst)
}

// Race condition stress test
func TestTokenBucketRaceConditions(t *testing.T) {
	rate := 100.0
	burst := 50.0
	tb := ratelimit.NewTokenBucket(rate, burst)

	duration := 500 * time.Millisecond // Shorter duration for race testing
	workers := 200                     // Many workers to stress test

	var operations int64
	var successes int64
	var wg sync.WaitGroup

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	// Mix of different operation patterns
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(workerID int) {
			defer wg.Done()

			for {
				select {
				case <-ctx.Done():
					return
				default:
					atomic.AddInt64(&operations, 1)

					// Mix of Allow and Wait calls
					if workerID%3 == 0 {
						// Allow pattern
						if tb.Allow(1) {
							atomic.AddInt64(&successes, 1)
						}
					} else {
						// Wait pattern with very short timeout
						waitCtx, cancel := context.WithTimeout(context.Background(), time.Microsecond*10)
						if err := tb.Wait(waitCtx, 1); err == nil {
							atomic.AddInt64(&successes, 1)
						}
						cancel()
					}
				}
			}
		}(i)
	}

	wg.Wait()

	totalOps := atomic.LoadInt64(&operations)
	totalSuccesses := atomic.LoadInt64(&successes)

	t.Logf("Race test - Operations: %d, Successes: %d, Duration: %v", totalOps, totalSuccesses, duration)
	t.Logf("Success rate: %.2f%%", float64(totalSuccesses)/float64(totalOps)*100)

	// Just ensure no panics and some reasonable behavior
	if totalOps == 0 {
		t.Error("No operations performed")
	}
	if totalSuccesses > totalOps {
		t.Error("More successes than operations - race condition detected")
	}
}
