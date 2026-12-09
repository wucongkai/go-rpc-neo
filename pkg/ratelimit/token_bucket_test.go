package ratelimit

import (
	"testing"
	"time"
)

func TestTokenBucketLazyRefill(t *testing.T) {
	now := time.Unix(1700000000, 0)
	limiter, err := newTokenBucketWithClock(5, 10, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new limiter failed: %v", err)
	}
	for i := 0; i < 5; i++ {
		if !limiter.TryAcquire() {
			t.Fatalf("expected permit %d to succeed", i)
		}
	}
	if limiter.TryAcquire() {
		t.Fatalf("expected bucket exhausted")
	}
	// 前进 250ms，应补充 2.5 个令牌 -> 允许 2 次获取
	now = now.Add(250 * time.Millisecond)
	if !limiter.TryAcquire() || !limiter.TryAcquire() {
		t.Fatalf("expected 2 refilled permits")
	}
	if limiter.TryAcquire() {
		t.Fatalf("expected 3rd acquire to fail")
	}
}
