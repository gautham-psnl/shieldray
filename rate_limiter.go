package main

import (
    "sync"
    "time"
)

type RateLimiter struct {
    mu        sync.Mutex
    capacity  int
    tokens    float64
    refillRate float64
    lastRefill time.Time
}

func NewRateLimiter(capacity int, refillRate float64) *RateLimiter {
    return &RateLimiter{
        capacity:   capacity,
        tokens:     float64(capacity),
        refillRate: refillRate,
        lastRefill: time.Now(),
    }
}

func (rl *RateLimiter) refill() {
    now := time.Now()

    elapsed := now.Sub(rl.lastRefill).Seconds()

    newTokens := elapsed * rl.refillRate

    rl.tokens += newTokens

    if rl.tokens > float64(rl.capacity) {
        rl.tokens = float64(rl.capacity)
    }

    rl.lastRefill = now
}


func (rl *RateLimiter) Allow() bool {
    rl.mu.Lock()
    defer rl.mu.Unlock()

    rl.refill()

    if rl.tokens >= 1 {
        rl.tokens--
        return true
    }

    return false
}


