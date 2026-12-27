package main

import (
    "net/http"
    "net/http/httptest"
    "strings"
    "testing"
)


func TestReceiverRateLimit(t *testing.T) {
    limiter := NewRateLimiter(1, 0.1)
    handler := idempotentReceiverHandler(nil, limiter)

    // First request consumes the only token.
    req1 := httptest.NewRequest(
        http.MethodPost,
        "/webhook",
        strings.NewReader("invalid json"),
    )
    rec1 := httptest.NewRecorder()
    handler(rec1, req1)

    // First request should fail JSON validation, not rate limiting.
    if rec1.Code != http.StatusBadRequest {
        t.Fatalf("expected 400, got %d", rec1.Code)
    }

    // Second request should be rejected by the rate limiter.
    req2 := httptest.NewRequest(
        http.MethodPost,
        "/webhook",
        strings.NewReader("invalid json"),
    )
    rec2 := httptest.NewRecorder()
    handler(rec2, req2)

    if rec2.Code != http.StatusTooManyRequests {
        t.Fatalf("expected 429, got %d", rec2.Code)
    }

    if rec2.Header().Get("Retry-After") != "1" {
        t.Fatalf("expected Retry-After: 1, got %q",
            rec2.Header().Get("Retry-After"))
    }
}