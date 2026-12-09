package filter

import (
	"context"
	"fmt"
	"log"
	"time"

	"go-rpc-neo/pkg/circuitbreaker"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/loadbalance"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/ratelimit"
	"go-rpc-neo/pkg/retry"
)

// ConsumerContext 消费端责任链执行上下文（V1/V2 共用）。
type ConsumerContext struct {
	Ctx                 context.Context
	ServiceName         string
	MethodName          string
	ProtocolVersion     byte // 1 = V1, 2 = V2
	Idempotent          bool
	DeadlineEpochMillis int64
	Config              *config.RpcConfig
	Candidates          []*model.ServiceMetaInfo
	SelectedInstance    *model.ServiceMetaInfo
	LoadBalancer        loadbalance.LoadBalancer
	RetryStrategy       retry.Strategy
	RateLimiterManager  *ratelimit.Manager
	BreakerManager      *circuitbreaker.Manager
	VerboseLogging      bool
	ReselectCount       int
}

func (c *ConsumerContext) RemainingDeadlineMillis() int64 {
	if c.DeadlineEpochMillis <= 0 {
		return 1<<62 - 1
	}
	return c.DeadlineEpochMillis - time.Now().UnixMilli()
}

func (c *ConsumerContext) EnsureDeadline() {
	if c.DeadlineEpochMillis > 0 {
		return
	}
	if c.Ctx != nil {
		if dl, ok := c.Ctx.Deadline(); ok {
			c.DeadlineEpochMillis = dl.UnixMilli()
			return
		}
	}
	timeoutMs := int64(5000)
	if c.Config != nil && c.Config.RequestTimeoutMillis > 0 {
		timeoutMs = c.Config.RequestTimeoutMillis
	}
	c.DeadlineEpochMillis = time.Now().Add(time.Duration(timeoutMs) * time.Millisecond).UnixMilli()
}

// DefaultConsumerFilters 消费端默认责任链顺序：
// Logging -> ClientRateLimit -> Deadline -> Compatibility -> LoadBalancer/Reselect -> CircuitBreaker -> IdempotentRetry
func DefaultConsumerFilters() []Filter[*ConsumerContext, any] {
	return []Filter[*ConsumerContext, any]{
		&ConsumerLoggingFilter{},
		&ClientRateLimitFilter{},
		&ConsumerDeadlineFilter{},
		&ProtocolCompatibilityFilter{},
		&LoadBalancerFilter{},
		&CircuitBreakerFilter{},
		&RetryFilter{},
	}
}

// InvokeConsumer 执行消费端完整责任链。
func InvokeConsumer(ctx *ConsumerContext, terminal Invocation[*ConsumerContext, any]) (any, error) {
	return Execute(DefaultConsumerFilters(), ctx, terminal)
}

// ConsumerLoggingFilter 消费端调用耗时与结果日志过滤器。
type ConsumerLoggingFilter struct{}

func (f *ConsumerLoggingFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	if !ctx.VerboseLogging {
		return chain.Proceed(ctx)
	}
	start := time.Now()
	res, err := chain.Proceed(ctx)
	cost := time.Since(start)
	addr := ""
	if ctx.SelectedInstance != nil {
		addr = ctx.SelectedInstance.Address()
	}
	if err != nil {
		log.Printf("[consumer] service=%s method=%s v=%d instance=%s cost=%v err=%v",
			ctx.ServiceName, ctx.MethodName, ctx.ProtocolVersion, addr, cost, err)
	} else {
		log.Printf("[consumer] service=%s method=%s v=%d instance=%s cost=%v status=OK",
			ctx.ServiceName, ctx.MethodName, ctx.ProtocolVersion, addr, cost)
	}
	return res, err
}

// ClientRateLimitFilter 消费端方法级令牌桶限流过滤器。
type ClientRateLimitFilter struct{}

func (f *ClientRateLimitFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	if ctx.Config == nil || !ctx.Config.ClientRateLimitEnabled {
		return chain.Proceed(ctx)
	}
	mgr := ctx.RateLimiterManager
	if mgr == nil {
		mgr = ratelimit.DefaultManager()
	}
	limiter, err := mgr.GetClientLimiter(ctx.ServiceName, ctx.MethodName, ctx.Config)
	if err != nil {
		return nil, err
	}
	if !limiter.TryAcquire() {
		return nil, &errs.RateLimitExceededError{
			Message: fmt.Sprintf("消费端方法限流触发: %s#%s", ctx.ServiceName, ctx.MethodName),
		}
	}
	return chain.Proceed(ctx)
}

// ConsumerDeadlineFilter 消费端绝对 Deadline 生成与前置检查。
type ConsumerDeadlineFilter struct{}

func (f *ConsumerDeadlineFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	ctx.EnsureDeadline()
	if ctx.RemainingDeadlineMillis() <= 0 {
		return nil, &errs.DeadlineExceededError{Message: "消费端请求发出前 Deadline 已到期"}
	}
	if ctx.Ctx != nil && ctx.Ctx.Err() != nil {
		return nil, &errs.DeadlineExceededError{Message: fmt.Sprintf("上下文已取消或超时: %v", ctx.Ctx.Err())}
	}
	return chain.Proceed(ctx)
}

// ProtocolCompatibilityFilter 路由前能力元数据筛选过滤器。
type ProtocolCompatibilityFilter struct{}

func (f *ProtocolCompatibilityFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	if len(ctx.Candidates) == 0 {
		return nil, &errs.NotFoundError{Message: fmt.Sprintf("未发现可用服务实例: %s", ctx.ServiceName)}
	}
	filtered := make([]*model.ServiceMetaInfo, 0, len(ctx.Candidates))
	for _, cand := range ctx.Candidates {
		if ctx.ProtocolVersion == protocol.ProtocolVersionV2 {
			if v2.IsCompatible(cand) {
				filtered = append(filtered, cand)
			}
		} else {
			if protocol.IsV1Compatible(ctx.Config, cand) {
				filtered = append(filtered, cand)
			}
		}
	}
	if len(filtered) == 0 {
		return nil, &errs.ProtocolNegotiationError{
			Message: fmt.Sprintf("服务 %s 不存在与当前协议(v%d)/编码兼容的实例", ctx.ServiceName, ctx.ProtocolVersion),
		}
	}
	ctx.Candidates = filtered
	return chain.Proceed(ctx)
}

// LoadBalancerFilter 负载均衡与故障剔除重选过滤器。
// 遇到熔断打开、握手协商失败、客户端 IO 背压或服务端 SERVER_DRAINING 时，剔除当前节点并重新选址。
type LoadBalancerFilter struct{}

func (f *LoadBalancerFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	remaining := append([]*model.ServiceMetaInfo(nil), ctx.Candidates...)
	lb := ctx.LoadBalancer
	if lb == nil {
		var err error
		lbName := loadbalance.KeyRoundRobin
		if ctx.Config != nil && ctx.Config.LoadBalancer != "" {
			lbName = ctx.Config.LoadBalancer
		}
		lb, err = loadbalance.Get(lbName)
		if err != nil {
			return nil, err
		}
	}

	params := map[string]string{
		"serviceName": ctx.ServiceName,
		"methodName":  ctx.MethodName,
	}

	var (
		lastUnavailable        error
		lastNegotiationFailure error
		lastBackpressure       error
		lastDraining           error
		circuitRejected        bool
	)

	for len(remaining) > 0 {
		selected := lb.Select(params, remaining)
		if selected == nil {
			return nil, fmt.Errorf("负载均衡器未选出有效实例")
		}
		ctx.SelectedInstance = selected
		res, err := chain.Proceed(ctx)
		if err == nil {
			return res, nil
		}
		if !errs.ShouldReselectInstance(err) {
			return nil, err
		}

		ctx.ReselectCount++
		if errs.IsProtocolNegotiation(err) {
			lastNegotiationFailure = err
		}
		if errs.IsIoBackpressure(err) {
			lastBackpressure = err
		}
		if errs.IsServerDraining(err) {
			lastDraining = err
		}
		if errs.IsCircuitBreakerOpen(err) {
			circuitRejected = true
		}
		lastUnavailable = err
		remaining = removeCandidate(remaining, selected)
	}

	if !circuitRejected && lastBackpressure == nil && lastDraining == nil && lastNegotiationFailure != nil {
		return nil, &errs.ProtocolNegotiationError{
			Message: "所有候选实例的连接能力协商均失败",
			Cause:   lastNegotiationFailure,
		}
	}
	if lastBackpressure != nil {
		return nil, &errs.IoBackpressureError{
			Message: fmt.Sprintf("所有候选实例的客户端写队列均已达到高水位: %v", lastBackpressure),
		}
	}
	if lastDraining != nil {
		return nil, &errs.ServerDrainingError{
			Message: fmt.Sprintf("所有候选服务实例都在优雅下线: %v", lastDraining),
		}
	}
	return nil, &errs.CircuitBreakerOpenError{
		Message: "所有兼容服务实例均已熔断或不可用",
		Cause:   lastUnavailable,
	}
}

func removeCandidate(list []*model.ServiceMetaInfo, target *model.ServiceMetaInfo) []*model.ServiceMetaInfo {
	out := make([]*model.ServiceMetaInfo, 0, len(list)-1)
	removed := false
	for _, item := range list {
		if !removed && item == target {
			removed = true
			continue
		}
		out = append(out, item)
	}
	return out
}

// CircuitBreakerFilter 实例级熔断过滤器；限流、背压、协商失败、draining 与 Deadline 不计入熔断失败率。
type CircuitBreakerFilter struct{}

func (f *CircuitBreakerFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	if ctx.Config == nil || !ctx.Config.CircuitBreakerEnabled {
		return chain.Proceed(ctx)
	}
	if ctx.SelectedInstance == nil {
		return nil, fmt.Errorf("熔断器必须在负载均衡之后执行")
	}
	mgr := ctx.BreakerManager
	if mgr == nil {
		mgr = circuitbreaker.DefaultManager()
	}
	instanceKey := ctx.SelectedInstance.Address()
	breaker, err := mgr.GetOrCreate(instanceKey, ctx.Config)
	if err != nil {
		return nil, err
	}
	if !breaker.TryAcquirePermission() {
		return nil, &errs.CircuitBreakerOpenError{
			Message: "服务实例已熔断: " + instanceKey,
		}
	}
	res, err := chain.Proceed(ctx)
	if err == nil {
		breaker.OnSuccess()
		return res, nil
	}
	if errs.ShouldIgnoreForCircuitBreaker(err) {
		breaker.OnIgnored()
	} else {
		breaker.OnFailure()
	}
	return nil, err
}

// RetryFilter 幂等重试过滤器：仅 Idempotent=true 时进入重试策略，且每次重试前复检绝对 Deadline。
type RetryFilter struct{}

func (f *RetryFilter) Filter(ctx *ConsumerContext, chain Chain[*ConsumerContext, any]) (any, error) {
	attempt := func() (any, error) {
		if ctx.RemainingDeadlineMillis() <= 0 {
			return nil, &errs.DeadlineExceededError{Message: "RPC Deadline 已到期"}
		}
		return chain.Proceed(ctx)
	}
	if !ctx.Idempotent {
		return attempt()
	}
	strategy := ctx.RetryStrategy
	if strategy == nil {
		strategyName := retry.KeyNo
		if ctx.Config != nil && ctx.Config.RetryStrategy != "" {
			strategyName = ctx.Config.RetryStrategy
		}
		var err error
		strategy, err = retry.Get(strategyName)
		if err != nil {
			return nil, err
		}
	}
	return strategy.DoRetry(ctx.Ctx, ctx.DeadlineEpochMillis, attempt)
}
