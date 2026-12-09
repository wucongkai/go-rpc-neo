package ratelimit

import (
	"fmt"
	"math"
	"sync"
	"time"

	"go-rpc-neo/pkg/config"
)

// TokenBucketRateLimiter 无后台补充线程的惰性令牌桶限流器。
type TokenBucketRateLimiter struct {
	capacity              int64
	refillTokensPerSecond float64
	nowFn                 func() time.Time

	mu              sync.Mutex
	availableTokens float64
	lastRefillTime  time.Time
}

func NewTokenBucket(capacity int64, refillTokensPerSecond float64) (*TokenBucketRateLimiter, error) {
	return newTokenBucketWithClock(capacity, refillTokensPerSecond, time.Now)
}

func newTokenBucketWithClock(capacity int64, refillTokensPerSecond float64, nowFn func() time.Time) (*TokenBucketRateLimiter, error) {
	if capacity <= 0 {
		return nil, fmt.Errorf("capacity 必须大于 0, got=%d", capacity)
	}
	if refillTokensPerSecond <= 0 || math.IsNaN(refillTokensPerSecond) || math.IsInf(refillTokensPerSecond, 0) {
		return nil, fmt.Errorf("refillTokensPerSecond 必须是有限正数, got=%v", refillTokensPerSecond)
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &TokenBucketRateLimiter{
		capacity:              capacity,
		refillTokensPerSecond: refillTokensPerSecond,
		nowFn:                 nowFn,
		availableTokens:       float64(capacity),
		lastRefillTime:        nowFn(),
	}, nil
}

func (l *TokenBucketRateLimiter) TryAcquire() bool {
	return l.TryAcquireN(1)
}

func (l *TokenBucketRateLimiter) TryAcquireN(permits int64) bool {
	if permits <= 0 || permits > l.capacity {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refillLocked()
	if l.availableTokens < float64(permits) {
		return false
	}
	l.availableTokens -= float64(permits)
	return true
}

func (l *TokenBucketRateLimiter) AvailableTokens() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refillLocked()
	return l.availableTokens
}

func (l *TokenBucketRateLimiter) Matches(capacity int64, refill float64) bool {
	return l.capacity == capacity && l.refillTokensPerSecond == refill
}

func (l *TokenBucketRateLimiter) refillLocked() {
	now := l.nowFn()
	elapsed := now.Sub(l.lastRefillTime)
	if elapsed <= 0 {
		return
	}
	refill := elapsed.Seconds() * l.refillTokensPerSecond
	l.availableTokens = math.Min(float64(l.capacity), l.availableTokens+refill)
	l.lastRefillTime = now
}

// Manager 管理消费端与提供端的方法级限流器，支持配置热变更自动重建。
type Manager struct {
	mu       sync.RWMutex
	limiters map[string]*TokenBucketRateLimiter
}

func NewManager() *Manager {
	return &Manager{limiters: make(map[string]*TokenBucketRateLimiter)}
}

var defaultManager = NewManager()

func DefaultManager() *Manager {
	return defaultManager
}

func (m *Manager) GetClientLimiter(service, method string, cfg *config.RpcConfig) (*TokenBucketRateLimiter, error) {
	key := "client:" + service + "#" + method
	return m.getOrCreate(key, cfg.ClientRateLimitCapacity, cfg.ClientRateLimitTokensPerSecond)
}

func (m *Manager) GetServerLimiter(service, method string, cfg *config.RpcConfig) (*TokenBucketRateLimiter, error) {
	key := "server:" + service + "#" + method
	return m.getOrCreate(key, cfg.ServerRateLimitCapacity, cfg.ServerRateLimitTokensPerSecond)
}

func (m *Manager) getOrCreate(key string, capacity int64, refill float64) (*TokenBucketRateLimiter, error) {
	m.mu.RLock()
	existing, ok := m.limiters[key]
	m.mu.RUnlock()
	if ok && existing.Matches(capacity, refill) {
		return existing, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok = m.limiters[key]; ok && existing.Matches(capacity, refill) {
		return existing, nil
	}
	created, err := NewTokenBucket(capacity, refill)
	if err != nil {
		return nil, err
	}
	m.limiters[key] = created
	return created, nil
}

func (m *Manager) Clear() {
	m.mu.Lock()
	m.limiters = make(map[string]*TokenBucketRateLimiter)
	m.mu.Unlock()
}
