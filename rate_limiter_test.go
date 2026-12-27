package main

import "testing"

func TestRateLimiter(t *testing.T) {
    limiter := NewRateLimiter(2, 1)

    if !limiter.Allow() {
        t.Fatal("first request should be allowed")
    }

    if !limiter.Allow() {
        t.Fatal("second request should be allowed")
    }

    if limiter.Allow() {
        t.Fatal("third request should be rejected")
    }
}


