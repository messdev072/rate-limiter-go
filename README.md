# Rate Limiter Go

A high-performance, thread-safe token bucket rate limiter implementation in Go.

## Features

- **Thread-Safe**: Built with concurrent access in mind using mutex protection
- **Token Bucket Algorithm**: Classic rate limiting with burst capacity support
- **Flexible API**: Both blocking (`Wait`) and non-blocking (`Allow`) methods
- **Context Support**: Graceful cancellation and timeout handling
- **Runtime Configuration**: Adjust rate and burst capacity on the fly
- **HTTP Middleware**: Ready-to-use middleware for web applications
- **High Performance**: Optimized for low latency and high throughput
- **Comprehensive Tests**: Thoroughly tested with race condition detection

## Installation

```bash
go get github.com/yourusername/rate-limiter-go
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "time"
    "rate-limiter-go/ratelimit"
)

func main() {
    // Create a limiter: 5 tokens/second, burst of 10
    limiter := ratelimit.NewTokenBucket(5.0, 10.0)
    
    // Non-blocking check
    if limiter.Allow(1) {
        fmt.Println("Request allowed!")
    } else {
        fmt.Println("Rate limited")
    }
    
    // Blocking wait with timeout
    ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
    defer cancel()
    
    if err := limiter.Wait(ctx, 1); err != nil {
        fmt.Printf("Rate limited: %v\n", err)
    } else {
        fmt.Println("Request processed after waiting")
    }
}
```

## API Reference

### TokenBucket

#### Constructor
```go
func NewTokenBucket(rate, burst float64) *TokenBucket
```
- `rate`: Tokens per second (must be > 0)
- `burst`: Maximum token capacity (must be > 0)

#### Methods

##### Allow
```go
func (tb *TokenBucket) Allow(n int) bool
```
Non-blocking method that tries to consume `n` tokens immediately.
- Returns `true` if tokens were available and consumed
- Returns `false` if insufficient tokens

##### Wait
```go
func (tb *TokenBucket) Wait(ctx context.Context, n int) error
```
Blocking method that waits until `n` tokens are available.
- Returns `nil` when tokens are successfully consumed
- Returns `ctx.Err()` if context is cancelled or times out

##### SetRate
```go
func (tb *TokenBucket) SetRate(rate float64)
```
Updates the token generation rate at runtime.

##### SetBurst
```go
func (tb *TokenBucket) SetBurst(burst float64)
```
Updates the burst capacity at runtime.

##### Snapshot
```go
func (tb *TokenBucket) Snapshot() (tokens, rate, burst float64)
```
Returns current state for monitoring and debugging.

## HTTP Middleware

```go
package main

import (
    "net/http"
    "time"
    "rate-limiter-go/ratelimit"
    "rate-limiter-go/middleware"
)

func main() {
    // Create limiter: 100 requests/second, burst of 50
    limiter := ratelimit.NewTokenBucket(100.0, 50.0)
    
    // Create middleware (non-blocking mode)
    rateLimitMiddleware := middleware.NewTokenBucketMiddleware(
        limiter, 
        false,           // wait = false (reject immediately)
        time.Second*1,   // timeout (ignored when wait=false)
    )
    
    // Create middleware (blocking mode with timeout)
    waitingMiddleware := middleware.NewTokenBucketMiddleware(
        limiter,
        true,            // wait = true (block until available)
        time.Second*2,   // timeout = 2 seconds
    )
    
    mux := http.NewServeMux()
    
    // Apply rate limiting to routes
    mux.Handle("/api/", rateLimitMiddleware(http.HandlerFunc(apiHandler)))
    mux.Handle("/upload/", waitingMiddleware(http.HandlerFunc(uploadHandler)))
    
    http.ListenAndServe(":8080", mux)
}

func apiHandler(w http.ResponseWriter, r *http.Request) {
    w.WriteHeader(http.StatusOK)
    w.Write([]byte("API response"))
}

func uploadHandler(w http.ResponseWriter, r *http.Request) {
    w.WriteHeader(http.StatusOK)
    w.Write([]byte("Upload processed"))
}
```

## Advanced Usage

### Rate Limiting Wrapper Function

```go
func RateLimitWrap(tb *ratelimit.TokenBucket, fn func()) func(ctx context.Context) error {
    return func(ctx context.Context) error {
        if err := tb.Wait(ctx, 1); err != nil {
            return err
        }
        fn()
        return nil
    }
}

// Usage
limiter := ratelimit.NewTokenBucket(10.0, 5.0)
wrappedFunc := RateLimitWrap(limiter, func() {
    fmt.Println("Rate-limited operation executed")
})

ctx := context.WithTimeout(context.Background(), time.Second*5)
if err := wrappedFunc(ctx); err != nil {
    fmt.Printf("Rate limited: %v\n", err)
}
```

### Dynamic Rate Adjustment

```go
limiter := ratelimit.NewTokenBucket(100.0, 50.0)

// Monitor and adjust based on load
go func() {
    ticker := time.NewTicker(time.Minute)
    defer ticker.Stop()
    
    for range ticker.C {
        tokens, rate, burst := limiter.Snapshot()
        fmt.Printf("Current state: %.2f tokens, rate: %.2f/sec, burst: %.2f\n", 
                   tokens, rate, burst)
        
        // Adjust rate based on some condition
        if shouldIncreaseRate() {
            limiter.SetRate(rate * 1.1) // Increase by 10%
        }
    }
}()
```

## Performance

The rate limiter is designed for high-performance scenarios:

- **Concurrency**: Supports thousands of concurrent goroutines
- **Accuracy**: Maintains rate accuracy within ±5% under load
- **Low Latency**: Minimal overhead for `Allow()` calls
- **Memory Efficient**: Small memory footprint per limiter instance

### Benchmark Results

```
BenchmarkTokenBucketAllow-8     10000000    150 ns/op    0 allocs/op
```

## Testing

Run the comprehensive test suite:

```bash
# Run all tests
go test -v

# Run with race detection
go test -race -v

# Run benchmarks
go test -bench=. -benchmem

# Run specific test
go test -run TestTokenBucketConcurrentAllow -v
```

### Test Coverage

The test suite includes:
- Concurrent access validation (50-200 goroutines)
- Rate accuracy verification (±10% tolerance)
- Race condition detection
- Burst behavior validation
- Long-running stability tests
- Mixed workload scenarios

## Use Cases

- **API Rate Limiting**: Protect APIs from abuse and overload
- **Request Throttling**: Control request rates to downstream services
- **Resource Protection**: Limit access to expensive operations
- **Traffic Shaping**: Smooth bursty traffic patterns
- **Fair Resource Sharing**: Ensure equitable resource distribution

## Algorithm Details

The token bucket algorithm works as follows:

1. **Tokens**: Generated at a constant rate (`rate` tokens/second)
2. **Bucket**: Stores up to `burst` tokens
3. **Request**: Consumes tokens when processing requests
4. **Blocking**: When insufficient tokens, either reject (`Allow`) or wait (`Wait`)

This provides:
- **Smooth rate limiting** for sustained traffic
- **Burst handling** for temporary spikes
- **Predictable behavior** under various load patterns

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Ensure all tests pass with `go test -race -v`
5. Submit a pull request

