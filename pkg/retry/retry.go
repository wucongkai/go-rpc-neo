package retry

import (
	"context"
	"time"

	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/spi"
)

const (
	KeyNo            = "no"
	KeyFixedInterval = "fixedInterval"
)

// Strategy 重试策略接口，仅用于幂等请求并严格遵守全局绝对 Deadline。
type Strategy interface {
	DoRetry(ctx context.Context, deadlineEpochMillis int64, fn func() (any, error)) (any, error)
}

// Registry 重试策略 SPI 注册表。
var Registry = spi.NewRegistry[Strategy]("RetryStrategy")

func init() {
	Registry.RegisterBuiltin(KeyNo, func() Strategy { return &NoRetryStrategy{} })
	Registry.RegisterBuiltin(KeyFixedInterval, func() Strategy {
		return &FixedIntervalRetryStrategy{
			MaxAttempts: 3,
			Interval:    3 * time.Second,
		}
	})
}

func Get(name string) (Strategy, error) {
	return Registry.Get(name)
}

// NoRetryStrategy 不重试。
type NoRetryStrategy struct{}

func (s *NoRetryStrategy) DoRetry(_ context.Context, _ int64, fn func() (any, error)) (any, error) {
	return fn()
}

// FixedIntervalRetryStrategy 固定间隔重试，遵守以下安全约束：
// 1. 握手失败、熔断打开、限流、背压、draining、Deadline 到期均不在同实例原地重试；
// 2. 重试退避等待时间绝不跨越全局绝对 Deadline。
type FixedIntervalRetryStrategy struct {
	MaxAttempts int
	Interval    time.Duration
}

func (s *FixedIntervalRetryStrategy) DoRetry(ctx context.Context, deadlineEpochMillis int64, fn func() (any, error)) (any, error) {
	maxAttempts := s.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	interval := s.Interval
	if interval <= 0 {
		interval = 3 * time.Second
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if deadlineEpochMillis > 0 && time.Now().UnixMilli() >= deadlineEpochMillis {
			return nil, &errs.DeadlineExceededError{Message: "RPC 重试前 Deadline 已到期"}
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}

		res, err := fn()
		if err == nil {
			return res, nil
		}
		lastErr = err

		if errs.ShouldSkipSameInstanceRetry(err) {
			return nil, err
		}
		if attempt >= maxAttempts {
			break
		}

		wait := interval
		if deadlineEpochMillis > 0 {
			remaining := time.Until(time.UnixMilli(deadlineEpochMillis))
			if remaining <= 0 {
				return nil, &errs.DeadlineExceededError{Message: "RPC 重试等待期间 Deadline 已到期"}
			}
			if remaining < wait {
				wait = remaining
			}
		}

		timer := time.NewTimer(wait)
		if ctx != nil {
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		} else {
			<-timer.C
		}
	}
	return nil, lastErr
}
