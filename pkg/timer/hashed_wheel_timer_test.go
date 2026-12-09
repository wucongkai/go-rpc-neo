package timer_test

import (
	"sync/atomic"
	"testing"
	"time"

	"go-rpc-neo/pkg/timer"
)

func TestHashedWheelTimerExpireAndCancel(t *testing.T) {
	w, err := timer.NewHashedWheelTimer(10*time.Millisecond, 64)
	if err != nil {
		t.Fatalf("new timer failed: %v", err)
	}
	defer w.Close()

	fired := make(chan struct{}, 1)
	if _, err := w.Schedule(35*time.Millisecond, func() {
		fired <- struct{}{}
	}); err != nil {
		t.Fatalf("schedule failed: %v", err)
	}

	var cancelledFired atomic.Bool
	cancelHandle, err := w.Schedule(35*time.Millisecond, func() {
		cancelledFired.Store(true)
	})
	if err != nil {
		t.Fatalf("schedule cancel target failed: %v", err)
	}
	if !cancelHandle.Cancel() {
		t.Fatalf("expected cancel to return true")
	}

	select {
	case <-fired:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timeout task did not fire in time")
	}
	time.Sleep(30 * time.Millisecond)
	if cancelledFired.Load() {
		t.Fatalf("cancelled task must not execute")
	}
	if pending := w.PendingTimeouts(); pending != 0 {
		t.Fatalf("expected 0 pending timeouts, got %d", pending)
	}
}

func TestHashedWheelTimer200kBatchCancelZeroResidual(t *testing.T) {
	w, err := timer.NewHashedWheelTimer(50*time.Millisecond, 512)
	if err != nil {
		t.Fatalf("new timer failed: %v", err)
	}
	defer w.Close()

	const count = 200_000
	handles := make([]*timer.Timeout, count)
	for i := 0; i < count; i++ {
		h, err := w.Schedule(10*time.Minute, func() {})
		if err != nil {
			t.Fatalf("schedule %d failed: %v", i, err)
		}
		handles[i] = h
	}
	start := time.Now()
	for i := 0; i < count; i++ {
		handles[i].Cancel()
	}
	elapsed := time.Since(start)
	if pending := w.PendingTimeouts(); pending != 0 {
		t.Fatalf("expected 0 residual timeouts after batch cancel, got %d", pending)
	}
	t.Logf("200,000 long timeouts cancelled in %v, residual=%d", elapsed, w.PendingTimeouts())
}
