package middleware

import (
	"context"
	"net/http"
	"rate-limiter-go/ratelimit"
	"strconv"
	"time"
)

// NewTokenBucketMiddleware returns an http.Handler wrapper that uses the given limiter.
// If wait is true, it will block up to `waitTimeout` for tokens; otherwise it rejects immediately.
func NewTokenBucketMiddleware(limiter *ratelimit.TokenBucket, wait bool, waitTimeout time.Duration) func(next http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if wait {
				ctx, cancle := context.WithTimeout(r.Context(), waitTimeout)
				defer cancle()
				if err := limiter.Wait(ctx, 1); err != nil {
					http.Error(w, "Rate limit exceeded (wait timeout)", http.StatusTooManyRequests)
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			//non-blocking
			if !limiter.Allow(1) {
				w.Header().Set("Retry-After", strconv.Itoa(int(1))) // suggest retry after 1 second
				http.Error(w, "Rate limit exceeded", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
