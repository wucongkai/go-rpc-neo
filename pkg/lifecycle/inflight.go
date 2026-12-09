package lifecycle

import (
	"sync"
	"sync/atomic"
	"time"
)

// InFlightRequestTracker 在途请求计数器。
// 通过“先递增、再复查接收状态”消除开始排空与新请求进入之间的并发竞态。
type InFlightRequestTracker struct {
	accepting atomic.Bool
	inFlight  atomic.Int64

	mu        sync.Mutex
	drainedCh chan struct{}
}

func NewInFlightRequestTracker() *InFlightRequestTracker {
	t := &InFlightRequestTracker{}
	t.accepting.Store(true)
	return t
}

// TryAcquire 尝试获取一次业务执行许可；返回 true 时调用方必须在响应写出完成后调用 Release。
func (t *InFlightRequestTracker) TryAcquire() bool {
	if !t.accepting.Load() {
		return false
	}
	t.inFlight.Add(1)
	if t.accepting.Load() {
		return true
	}
	t.Release()
	return false
}

// Release 释放一次在途请求计数；当计数归零且处于排空状态时唤醒等待者。
func (t *InFlightRequestTracker) Release() {
	remaining := t.inFlight.Add(-1)
	if remaining < 0 {
		t.inFlight.Add(1)
		panic("in-flight request count cannot be negative")
	}
	if remaining == 0 {
		t.notifyDrained()
	}
}

// StopAcceptingRequests 进入排空阶段，拒绝后续新业务请求。
func (t *InFlightRequestTracker) StopAcceptingRequests() {
	t.accepting.Store(false)
	if t.inFlight.Load() == 0 {
		t.notifyDrained()
	}
}

// AwaitDrained 等待在途请求全部归零，超时返回 false。
func (t *InFlightRequestTracker) AwaitDrained(timeout time.Duration) bool {
	if t.inFlight.Load() == 0 {
		return true
	}
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		t.mu.Lock()
		if t.inFlight.Load() == 0 {
			t.mu.Unlock()
			return true
		}
		if t.drainedCh == nil {
			t.drainedCh = make(chan struct{})
		}
		ch := t.drainedCh
		t.mu.Unlock()

		select {
		case <-ch:
			if t.inFlight.Load() == 0 {
				return true
			}
		case <-timer.C:
			return t.inFlight.Load() == 0
		}
	}
}

func (t *InFlightRequestTracker) IsAcceptingRequests() bool {
	return t.accepting.Load()
}

func (t *InFlightRequestTracker) InFlightCount() int64 {
	return t.inFlight.Load()
}

func (t *InFlightRequestTracker) notifyDrained() {
	t.mu.Lock()
	if t.drainedCh != nil {
		close(t.drainedCh)
		t.drainedCh = nil
	}
	t.mu.Unlock()
}
