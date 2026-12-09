package proxy

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/pkg/circuitbreaker"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/filter"
	"go-rpc-neo/pkg/loadbalance"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/ratelimit"
	"go-rpc-neo/pkg/registry"
	"go-rpc-neo/pkg/retry"
	"go-rpc-neo/pkg/tolerant"
	"go-rpc-neo/pkg/transport"
)

// CallOptions 单次 RPC 调用的可选参数（幂等标记、超时、服务版本、降级回调等）。
type CallOptions struct {
	Idempotent     bool
	ServiceVersion string
	Timeout        time.Duration
	DirectTarget   *model.ServiceMetaInfo
	FallbackFn     func() (any, error)
	VerboseLogging bool
}

type CallOption func(*CallOptions)

func WithIdempotent() CallOption {
	return func(o *CallOptions) { o.Idempotent = true }
}

func WithServiceVersion(v string) CallOption {
	return func(o *CallOptions) { o.ServiceVersion = v }
}

func WithTimeout(d time.Duration) CallOption {
	return func(o *CallOptions) { o.Timeout = d }
}

func WithDirectTarget(meta *model.ServiceMetaInfo) CallOption {
	return func(o *CallOptions) { o.DirectTarget = meta }
}

func WithFallback(fn func() (any, error)) CallOption {
	return func(o *CallOptions) { o.FallbackFn = fn }
}

func WithVerboseLogging(enabled bool) CallOption {
	return func(o *CallOptions) { o.VerboseLogging = enabled }
}

func applyCallOptions(opts []CallOption) CallOptions {
	o := CallOptions{
		ServiceVersion: model.DefaultServiceVersion,
	}
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// V1Proxy 高层 V1 消费端代理：整合注册发现、Mock、消费端完整治理责任链、长连接多路复用与容错策略。
type V1Proxy struct {
	Registry       registry.Registry
	Client         *transport.V1Client
	ConfigOverride *config.RpcConfig
	RateLimiterMgr *ratelimit.Manager
	BreakerMgr     *circuitbreaker.Manager
}

func NewV1Proxy(reg registry.Registry) *V1Proxy {
	return &V1Proxy{
		Registry: reg,
		Client:   transport.DefaultV1Client,
	}
}

func (p *V1Proxy) currentConfig() *config.RpcConfig {
	if p.ConfigOverride != nil {
		return p.ConfigOverride
	}
	return config.Get()
}

func (p *V1Proxy) client() *transport.V1Client {
	if p.Client != nil {
		return p.Client
	}
	return transport.DefaultV1Client
}

// Invoke 发起一次 V1 RPC 调用。
func (p *V1Proxy) Invoke(
	ctx context.Context,
	serviceName string,
	methodName string,
	args []any,
	opts ...CallOption,
) (*model.RpcResponse, error) {
	cfg := p.currentConfig()
	co := applyCallOptions(opts)

	if cfg.Mock {
		return &model.RpcResponse{
			Data:    nil,
			Message: fmt.Sprintf("mock response for %s#%s", serviceName, methodName),
		}, nil
	}

	var candidates []*model.ServiceMetaInfo
	if co.DirectTarget != nil {
		candidates = []*model.ServiceMetaInfo{co.DirectTarget}
	} else {
		if p.Registry == nil {
			return nil, fmt.Errorf("未配置注册中心且未指定直连目标")
		}
		meta := &model.ServiceMetaInfo{
			ServiceName:    serviceName,
			ServiceVersion: co.ServiceVersion,
		}
		var err error
		candidates, err = p.Registry.ServiceDiscovery(meta.ServiceKey())
		if err != nil {
			return nil, err
		}
	}

	var deadlineMs int64
	if co.Timeout > 0 {
		deadlineMs = time.Now().Add(co.Timeout).UnixMilli()
	}

	lb, err := loadbalance.Get(cfg.LoadBalancer)
	if err != nil {
		return nil, err
	}
	rt, err := retry.Get(cfg.RetryStrategy)
	if err != nil {
		return nil, err
	}

	req := &model.RpcRequest{
		ServiceName:         serviceName,
		MethodName:          methodName,
		Args:                args,
		ServiceVersion:      co.ServiceVersion,
		DeadlineEpochMillis: deadlineMs,
		Idempotent:          co.Idempotent,
	}

	fCtx := &filter.ConsumerContext{
		Ctx:                 ctx,
		ServiceName:         serviceName,
		MethodName:          methodName,
		ProtocolVersion:     protocol.ProtocolVersionV1,
		Idempotent:          co.Idempotent,
		DeadlineEpochMillis: deadlineMs,
		Config:              cfg,
		Candidates:          candidates,
		LoadBalancer:        lb,
		RetryStrategy:       rt,
		RateLimiterManager:  p.RateLimiterMgr,
		BreakerManager:      p.BreakerMgr,
		VerboseLogging:      co.VerboseLogging,
	}

	res, err := filter.InvokeConsumer(fCtx, func(fc *filter.ConsumerContext) (any, error) {
		req.DeadlineEpochMillis = fc.DeadlineEpochMillis
		return p.client().DoRequest(fc.Ctx, req, fc.SelectedInstance)
	})
	if err != nil {
		tolStrategy, tErr := tolerant.Get(cfg.TolerantStrategy)
		if tErr != nil {
			return nil, err
		}
		tolRes, tolErr := tolStrategy.DoTolerant(&tolerant.Context{
			ServiceName: serviceName,
			MethodName:  methodName,
			FallbackFn:  co.FallbackFn,
		}, err)
		if tolErr != nil {
			return nil, tolErr
		}
		if r, ok := tolRes.(*model.RpcResponse); ok {
			return r, nil
		}
		return &model.RpcResponse{Data: tolRes, Message: "tolerant fallback"}, nil
	}
	return res.(*model.RpcResponse), nil
}

// V2Proxy 高层 V2 跨语言 Protobuf 消费端客户端：整合注册发现、V2 能力筛选、完整治理链、故障换址与容错。
type V2Proxy struct {
	Registry       registry.Registry
	Client         *transport.V2Client
	ConfigOverride *config.RpcConfig
	RateLimiterMgr *ratelimit.Manager
	BreakerMgr     *circuitbreaker.Manager
}

func NewV2Proxy(reg registry.Registry) *V2Proxy {
	return &V2Proxy{
		Registry: reg,
		Client:   transport.DefaultV2Client,
	}
}

func (p *V2Proxy) currentConfig() *config.RpcConfig {
	if p.ConfigOverride != nil {
		return p.ConfigOverride
	}
	return config.Get()
}

func (p *V2Proxy) client() *transport.V2Client {
	if p.Client != nil {
		return p.Client
	}
	return transport.DefaultV2Client
}

// InvokeDirect 无注册中心直连调用 V2 Protobuf 服务。
func (p *V2Proxy) InvokeDirect(
	ctx context.Context,
	host string,
	port int,
	service string,
	method string,
	req proto.Message,
	respOut proto.Message,
	opts ...CallOption,
) error {
	target := &model.ServiceMetaInfo{
		ServiceName:    service,
		ServiceVersion: model.DefaultServiceVersion,
		ServiceHost:    host,
		ServicePort:    port,
	}
	v2.ApplyProviderCapabilities(target)
	opts = append(opts, WithDirectTarget(target))
	return p.Invoke(ctx, service, method, req, respOut, opts...)
}

// Invoke 通过注册中心或直连目标执行 V2 Protobuf 调用（走完整消费端治理责任链）。
func (p *V2Proxy) Invoke(
	ctx context.Context,
	service string,
	method string,
	req proto.Message,
	respOut proto.Message,
	opts ...CallOption,
) error {
	cfg := p.currentConfig()
	co := applyCallOptions(opts)

	var candidates []*model.ServiceMetaInfo
	if co.DirectTarget != nil {
		candidates = []*model.ServiceMetaInfo{co.DirectTarget}
	} else {
		if p.Registry == nil {
			return fmt.Errorf("未配置注册中心且未指定直连目标")
		}
		meta := &model.ServiceMetaInfo{
			ServiceName:    service,
			ServiceVersion: co.ServiceVersion,
		}
		var err error
		candidates, err = p.Registry.ServiceDiscovery(meta.ServiceKey())
		if err != nil {
			return err
		}
	}

	var deadlineMs int64
	if co.Timeout > 0 {
		deadlineMs = time.Now().Add(co.Timeout).UnixMilli()
	}

	lb, err := loadbalance.Get(cfg.LoadBalancer)
	if err != nil {
		return err
	}
	rt, err := retry.Get(cfg.RetryStrategy)
	if err != nil {
		return err
	}

	fCtx := &filter.ConsumerContext{
		Ctx:                 ctx,
		ServiceName:         service,
		MethodName:          method,
		ProtocolVersion:     protocol.ProtocolVersionV2,
		Idempotent:          co.Idempotent,
		DeadlineEpochMillis: deadlineMs,
		Config:              cfg,
		Candidates:          candidates,
		LoadBalancer:        lb,
		RetryStrategy:       rt,
		RateLimiterManager:  p.RateLimiterMgr,
		BreakerManager:      p.BreakerMgr,
		VerboseLogging:      co.VerboseLogging,
	}

	_, err = filter.InvokeConsumer(fCtx, func(fc *filter.ConsumerContext) (any, error) {
		return nil, p.client().DoRequest(
			fc.Ctx, fc.SelectedInstance, service, method, req, respOut, fc.DeadlineEpochMillis,
		)
	})
	if err != nil {
		tolStrategy, tErr := tolerant.Get(cfg.TolerantStrategy)
		if tErr != nil {
			return err
		}
		_, tolErr := tolStrategy.DoTolerant(&tolerant.Context{
			ServiceName: service,
			MethodName:  method,
			FallbackFn:  co.FallbackFn,
		}, err)
		return tolErr
	}
	return nil
}
