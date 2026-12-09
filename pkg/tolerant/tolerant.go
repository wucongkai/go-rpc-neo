package tolerant

import (
	"log"

	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/spi"
)

const (
	KeyFailFast = "failFast"
	KeyFailSafe = "failSafe"
	KeyFailOver = "failOver"
	KeyFailBack = "failBack"
)

// Context 容错回调上下文，支持 FailOver 重新尝试备用实例或 FailBack 执行降级回调。
type Context struct {
	ServiceName string
	MethodName  string
	FallbackFn  func() (any, error)
	FailOverFn  func() (any, error)
}

// Strategy 容错策略接口。
type Strategy interface {
	DoTolerant(ctx *Context, err error) (any, error)
}

// Registry 容错策略 SPI 注册表。
var Registry = spi.NewRegistry[Strategy]("TolerantStrategy")

func init() {
	Registry.RegisterBuiltin(KeyFailFast, func() Strategy { return &FailFastStrategy{} })
	Registry.RegisterBuiltin(KeyFailSafe, func() Strategy { return &FailSafeStrategy{} })
	Registry.RegisterBuiltin(KeyFailOver, func() Strategy { return &FailOverStrategy{} })
	Registry.RegisterBuiltin(KeyFailBack, func() Strategy { return &FailBackStrategy{} })
}

func Get(name string) (Strategy, error) {
	return Registry.Get(name)
}

// FailFastStrategy 快速失败：直接向外抛出异常。
type FailFastStrategy struct{}

func (s *FailFastStrategy) DoTolerant(_ *Context, err error) (any, error) {
	return nil, err
}

// FailSafeStrategy 静默处理：记录日志并返回空响应。
type FailSafeStrategy struct{}

func (s *FailSafeStrategy) DoTolerant(ctx *Context, err error) (any, error) {
	if ctx != nil {
		log.Printf("[go-rpc-neo][failSafe] service=%s method=%s err=%v", ctx.ServiceName, ctx.MethodName, err)
	}
	return &model.RpcResponse{Message: "failSafe ignored error"}, nil
}

// FailOverStrategy 故障转移：尝试调用上下文提供的备用节点回调。
type FailOverStrategy struct{}

func (s *FailOverStrategy) DoTolerant(ctx *Context, err error) (any, error) {
	if ctx != nil && ctx.FailOverFn != nil {
		return ctx.FailOverFn()
	}
	return nil, err
}

// FailBackStrategy 失败降级：执行降级服务或返回默认降级结果。
type FailBackStrategy struct{}

func (s *FailBackStrategy) DoTolerant(ctx *Context, err error) (any, error) {
	if ctx != nil && ctx.FallbackFn != nil {
		return ctx.FallbackFn()
	}
	return &model.RpcResponse{Message: "failBack default response"}, nil
}
