package circuitbreaker

import (
	"fmt"
	"math"
	"sync"
	"time"

	"go-rpc-neo/pkg/config"
)

// State 熔断器三态状态机。
type State string

const (
	StateClosed   State = "CLOSED"
	StateOpen     State = "OPEN"
	StateHalfOpen State = "HALF_OPEN"
)

// CircuitBreaker 基于最近 N 次调用滑动窗口失败率的实例级熔断器。
type CircuitBreaker struct {
	windowSize             int
	minimumCalls           int
	failureRateThreshold   float64
	openDuration           time.Duration
	halfOpenPermittedCalls int
	nowFn                  func() time.Time

	mu                sync.Mutex
	state             State
	failureWindow     []bool
	windowIndex       int
	recordedCalls     int
	recordedFailures  int
	openedAt          time.Time
	halfOpenInFlight  int
	halfOpenSuccesses int
}

func NewCircuitBreaker(
	windowSize int,
	minimumCalls int,
	failureRateThreshold float64,
	openDuration time.Duration,
	halfOpenPermittedCalls int,
) (*CircuitBreaker, error) {
	return newCircuitBreakerWithClock(
		windowSize, minimumCalls, failureRateThreshold, openDuration, halfOpenPermittedCalls, time.Now,
	)
}

func newCircuitBreakerWithClock(
	windowSize int,
	minimumCalls int,
	failureRateThreshold float64,
	openDuration time.Duration,
	halfOpenPermittedCalls int,
	nowFn func() time.Time,
) (*CircuitBreaker, error) {
	if windowSize <= 0 || minimumCalls <= 0 || minimumCalls > windowSize {
		return nil, fmt.Errorf("minimumCalls 必须介于 1 和 windowSize 之间")
	}
	if failureRateThreshold <= 0 || failureRateThreshold > 100 || math.IsNaN(failureRateThreshold) {
		return nil, fmt.Errorf("failureRateThreshold 必须介于 (0, 100]")
	}
	if openDuration <= 0 || halfOpenPermittedCalls <= 0 {
		return nil, fmt.Errorf("openDuration 和 halfOpenPermittedCalls 必须大于 0")
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &CircuitBreaker{
		windowSize:             windowSize,
		minimumCalls:           minimumCalls,
		failureRateThreshold:   failureRateThreshold,
		openDuration:           openDuration,
		halfOpenPermittedCalls: halfOpenPermittedCalls,
		nowFn:                  nowFn,
		state:                  StateClosed,
		failureWindow:          make([]bool, windowSize),
	}, nil
}

func (cb *CircuitBreaker) TryAcquirePermission() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateOpen {
		if cb.nowFn().Sub(cb.openedAt) < cb.openDuration {
			return false
		}
		cb.state = StateHalfOpen
		cb.halfOpenInFlight = 0
		cb.halfOpenSuccesses = 0
	}
	if cb.state == StateHalfOpen {
		if cb.halfOpenInFlight >= cb.halfOpenPermittedCalls {
			return false
		}
		cb.halfOpenInFlight++
	}
	return true
}

func (cb *CircuitBreaker) OnSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateHalfOpen {
		if cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		cb.halfOpenSuccesses++
		if cb.halfOpenSuccesses >= cb.halfOpenPermittedCalls {
			cb.closeCircuitLocked()
		}
		return
	}
	if cb.state == StateClosed {
		cb.recordClosedCallLocked(false)
	}
}

func (cb *CircuitBreaker) OnFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateHalfOpen {
		if cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		cb.openCircuitLocked()
		return
	}
	if cb.state == StateClosed {
		cb.recordClosedCallLocked(true)
	}
}

// OnIgnored 协商失败、限流、背压、draining 等非实例业务故障不计入失败率，但释放半开探测名额。
func (cb *CircuitBreaker) OnIgnored() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateHalfOpen && cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}
}

func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateOpen && cb.nowFn().Sub(cb.openedAt) >= cb.openDuration {
		return StateHalfOpen
	}
	return cb.state
}

func (cb *CircuitBreaker) FailureRate() float64 {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.recordedCalls == 0 {
		return 0
	}
	return float64(cb.recordedFailures) * 100.0 / float64(cb.recordedCalls)
}

func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.closeCircuitLocked()
}

func (cb *CircuitBreaker) Matches(windowSize, minCalls int, threshold float64, openDuration time.Duration, halfOpen int) bool {
	return cb.windowSize == windowSize &&
		cb.minimumCalls == minCalls &&
		cb.failureRateThreshold == threshold &&
		cb.openDuration == openDuration &&
		cb.halfOpenPermittedCalls == halfOpen
}

func (cb *CircuitBreaker) recordClosedCallLocked(failed bool) {
	if cb.recordedCalls == cb.windowSize {
		if cb.failureWindow[cb.windowIndex] {
			cb.recordedFailures--
		}
	} else {
		cb.recordedCalls++
	}
	cb.failureWindow[cb.windowIndex] = failed
	if failed {
		cb.recordedFailures++
	}
	cb.windowIndex = (cb.windowIndex + 1) % cb.windowSize

	rate := float64(cb.recordedFailures) * 100.0 / float64(cb.recordedCalls)
	if cb.recordedCalls >= cb.minimumCalls && rate >= cb.failureRateThreshold {
		cb.openCircuitLocked()
	}
}

func (cb *CircuitBreaker) openCircuitLocked() {
	cb.state = StateOpen
	cb.openedAt = cb.nowFn()
	cb.halfOpenInFlight = 0
	cb.halfOpenSuccesses = 0
}

func (cb *CircuitBreaker) closeCircuitLocked() {
	cb.state = StateClosed
	cb.windowIndex = 0
	cb.recordedCalls = 0
	cb.recordedFailures = 0
	cb.halfOpenInFlight = 0
	cb.halfOpenSuccesses = 0
	for i := range cb.failureWindow {
		cb.failureWindow[i] = false
	}
}

// Manager 实例级熔断器管理器。
type Manager struct {
	mu       sync.RWMutex
	breakers map[string]*CircuitBreaker
}

func NewManager() *Manager {
	return &Manager{breakers: make(map[string]*CircuitBreaker)}
}

var defaultManager = NewManager()

func DefaultManager() *Manager {
	return defaultManager
}

func (m *Manager) GetOrCreate(instanceKey string, cfg *config.RpcConfig) (*CircuitBreaker, error) {
	openDur := time.Duration(cfg.CircuitBreakerOpenDurationMillis) * time.Millisecond
	m.mu.RLock()
	existing, ok := m.breakers[instanceKey]
	m.mu.RUnlock()
	if ok && existing.Matches(
		cfg.CircuitBreakerWindowSize,
		cfg.CircuitBreakerMinimumCalls,
		cfg.CircuitBreakerFailureRateThreshold,
		openDur,
		cfg.CircuitBreakerHalfOpenPermittedCalls,
	) {
		return existing, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok = m.breakers[instanceKey]; ok && existing.Matches(
		cfg.CircuitBreakerWindowSize,
		cfg.CircuitBreakerMinimumCalls,
		cfg.CircuitBreakerFailureRateThreshold,
		openDur,
		cfg.CircuitBreakerHalfOpenPermittedCalls,
	) {
		return existing, nil
	}
	created, err := NewCircuitBreaker(
		cfg.CircuitBreakerWindowSize,
		cfg.CircuitBreakerMinimumCalls,
		cfg.CircuitBreakerFailureRateThreshold,
		openDur,
		cfg.CircuitBreakerHalfOpenPermittedCalls,
	)
	if err != nil {
		return nil, err
	}
	m.breakers[instanceKey] = created
	return created, nil
}

func (m *Manager) Clear() {
	m.mu.Lock()
	m.breakers = make(map[string]*CircuitBreaker)
	m.mu.Unlock()
}
