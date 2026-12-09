package circuitbreaker

import (
	"testing"
	"time"
)

func TestCircuitBreakerStateTransitionsAndIgnoredErrors(t *testing.T) {
	now := time.Unix(1700000000, 0)
	cb, err := newCircuitBreakerWithClock(4, 4, 50, 5*time.Second, 1, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new breaker failed: %v", err)
	}

	// 2 成功 + 2 失败 => 50% 失败率触发 OPEN
	cb.OnSuccess()
	cb.OnSuccess()
	cb.OnFailure()
	cb.OnIgnored() // 被忽略的错误不计入窗口
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED before reaching minCalls=4, got %s", cb.State())
	}
	cb.OnFailure()
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN at 50%% failure rate, got %s", cb.State())
	}
	if cb.TryAcquirePermission() {
		t.Fatalf("OPEN state must reject calls")
	}

	// 等待 5s 进入 HALF_OPEN，仅允许 1 个并发探测
	now = now.Add(5 * time.Second)
	if !cb.TryAcquirePermission() {
		t.Fatalf("expected first half-open probe to be permitted")
	}
	if cb.TryAcquirePermission() {
		t.Fatalf("expected second concurrent half-open probe to be rejected")
	}
	// 半开探测遇到 Ignored 释放名额但不打开熔断
	cb.OnIgnored()
	if !cb.TryAcquirePermission() {
		t.Fatalf("expected probe slot released after OnIgnored")
	}
	// 半开探测成功恢复 CLOSED
	cb.OnSuccess()
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after half-open success, got %s", cb.State())
	}
}
