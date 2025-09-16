package main

import (
	"context"
	"fmt"
	"rate-limiter-go/ratelimit"
	"time"
)

func RateLimitWrap(tb *ratelimit.TokenBucket, fn func()) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if err := tb.Wait(ctx, 1); err != nil {
			return err
		}
		fn()
		return nil
	}
}

func main() {
	tb := ratelimit.NewTokenBucket(5, 10) // 5 tokens/sec, burst of 10

	wrapped := RateLimitWrap(tb, func() {
		fmt.Println("doing word", time.Now())
	})

	ctx, cancle := context.WithTimeout(context.Background(), time.Second*10)
	defer cancle()
	if err := wrapped(ctx); err != nil {
		fmt.Println("error:", err)
	}
}
