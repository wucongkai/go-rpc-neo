package filter

import (
	"context"
	"fmt"
	"log"
	"time"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/ratelimit"
)

// ProviderContext 提供端责任链上下文。
type ProviderContext struct {
	Ctx                 context.Context
	ServiceName         string
	MethodName          string
	RequestID           int64
	DeadlineEpochMillis int64
	Config              *config.RpcConfig
	RateLimiterManager  *ratelimit.Manager
	VerboseLogging      bool
}

// DefaultProviderFilters 提供端默认责任链顺序：
// Logging -> Deadline -> ServerRateLimit -> Service Invocation
func DefaultProviderFilters() []Filter[*ProviderContext, any] {
	return []Filter[*ProviderContext, any]{
		&ProviderLoggingFilter{},
		&ProviderDeadlineFilter{},
		&ServerRateLimitFilter{},
	}
}

// InvokeProvider 执行提供端责任链。
func InvokeProvider(ctx *ProviderContext, terminal Invocation[*ProviderContext, any]) (any, error) {
	return Execute(DefaultProviderFilters(), ctx, terminal)
}

type ProviderLoggingFilter struct{}

func (f *ProviderLoggingFilter) Filter(ctx *ProviderContext, chain Chain[*ProviderContext, any]) (any, error) {
	if !ctx.VerboseLogging {
		return chain.Proceed(ctx)
	}
	start := time.Now()
	res, err := chain.Proceed(ctx)
	cost := time.Since(start)
	if err != nil {
		log.Printf("[provider] reqId=%d service=%s method=%s cost=%v err=%v",
			ctx.RequestID, ctx.ServiceName, ctx.MethodName, cost, err)
	} else {
		log.Printf("[provider] reqId=%d service=%s method=%s cost=%v status=OK",
			ctx.RequestID, ctx.ServiceName, ctx.MethodName, cost)
	}
	return res, err
}

type ProviderDeadlineFilter struct{}

func (f *ProviderDeadlineFilter) Filter(ctx *ProviderContext, chain Chain[*ProviderContext, any]) (any, error) {
	if ctx.DeadlineEpochMillis > 0 && time.Now().UnixMilli() >= ctx.DeadlineEpochMillis {
		return nil, &errs.DeadlineExceededError{
			Message: fmt.Sprintf("服务端收到请求时 Deadline 已过期: %s#%s", ctx.ServiceName, ctx.MethodName),
		}
	}
	if ctx.Ctx == nil {
		ctx.Ctx = context.Background()
	}
	if ctx.DeadlineEpochMillis > 0 {
		var cancel context.CancelFunc
		ctx.Ctx, cancel = context.WithDeadline(ctx.Ctx, time.UnixMilli(ctx.DeadlineEpochMillis))
		defer cancel()
	}
	return chain.Proceed(ctx)
}

type ServerRateLimitFilter struct{}

func (f *ServerRateLimitFilter) Filter(ctx *ProviderContext, chain Chain[*ProviderContext, any]) (any, error) {
	cfg := ctx.Config
	if cfg == nil {
		cfg = config.Get()
	}
	if !cfg.ServerRateLimitEnabled {
		return chain.Proceed(ctx)
	}
	mgr := ctx.RateLimiterManager
	if mgr == nil {
		mgr = ratelimit.DefaultManager()
	}
	limiter, err := mgr.GetServerLimiter(ctx.ServiceName, ctx.MethodName, cfg)
	if err != nil {
		return nil, err
	}
	if !limiter.TryAcquire() {
		return nil, &errs.RateLimitExceededError{
			Message: fmt.Sprintf("提供端方法限流触发: %s#%s", ctx.ServiceName, ctx.MethodName),
		}
	}
	return chain.Proceed(ctx)
}
