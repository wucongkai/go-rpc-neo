package v2

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol/v2pb"
)

const (
	WireProtocolV1        = "wheel-rpc-v1"
	WireProtocolV2        = "wheel-rpc-v2"
	SchemaProtobuf        = "protobuf"
	SchemaVersionV1       = "1"
	CodecProtobufBinary   = "protobuf-binary"
	CodecProtobufBinaryID = 4
	DeadlineAttachmentKey = "rpc-deadline-epoch-ms"
)

// ApplyProviderCapabilities 写入 V2 Protobuf 跨语言服务能力声明。
func ApplyProviderCapabilities(meta *model.ServiceMetaInfo) {
	if meta == nil {
		return
	}
	meta.SupportedWireProtocols = appendUnique(meta.SupportedWireProtocols, WireProtocolV2)
	meta.SupportedSchemas = appendUnique(meta.SupportedSchemas, SchemaProtobuf)
	meta.SupportedSchemaVersions = appendUnique(meta.SupportedSchemaVersions, SchemaVersionV1)
	meta.SupportedPayloadCodecs = appendUnique(meta.SupportedPayloadCodecs, CodecProtobufBinary)
}

// IsCompatible 路由前筛选：确保目标实例完整声明了 V2 Protobuf 能力。
func IsCompatible(meta *model.ServiceMetaInfo) bool {
	if meta == nil {
		return false
	}
	return containsNorm(meta.SupportedWireProtocols, WireProtocolV2) &&
		containsNorm(meta.SupportedSchemas, SchemaProtobuf) &&
		containsNorm(meta.SupportedSchemaVersions, SchemaVersionV1) &&
		containsNorm(meta.SupportedPayloadCodecs, CodecProtobufBinary)
}

func Join(values []string) string {
	if len(values) == 0 {
		return ""
	}
	seen := make(map[string]struct{}, len(values))
	res := make([]string, 0, len(values))
	for _, v := range values {
		if n := normalize(v); n != "" {
			if _, dup := seen[n]; !dup {
				seen[n] = struct{}{}
				res = append(res, n)
			}
		}
	}
	return strings.Join(res, ",")
}

func Parse(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	res := make([]string, 0)
	for _, item := range strings.Split(raw, ",") {
		if n := normalize(item); n != "" {
			if _, dup := seen[n]; !dup {
				seen[n] = struct{}{}
				res = append(res, n)
			}
		}
	}
	return res
}

// MethodHandler V2 Protobuf 业务方法处理函数。
type MethodHandler func(ctx context.Context, req proto.Message) (proto.Message, error)

type methodRegistration struct {
	service    string
	method     string
	newRequest func() proto.Message
	handler    MethodHandler
}

// ServiceRegistry V2 Protobuf 服务方法注册表。
type ServiceRegistry struct {
	mu      sync.RWMutex
	methods map[string]methodRegistration
}

func NewServiceRegistry() *ServiceRegistry {
	return &ServiceRegistry{
		methods: make(map[string]methodRegistration),
	}
}

// DefaultRegistry 全局默认 V2 Protobuf 服务注册表。
var DefaultRegistry = NewServiceRegistry()

func methodKey(service, method string) string {
	return service + "/" + method
}

// Register 注册一个 V2 Protobuf 方法处理器。
func (r *ServiceRegistry) Register(service, method string, newRequest func() proto.Message, handler MethodHandler) error {
	if strings.TrimSpace(service) == "" || strings.TrimSpace(method) == "" {
		return fmt.Errorf("service 和 method 不能为空")
	}
	if newRequest == nil || handler == nil {
		return fmt.Errorf("newRequest 和 handler 不能为空")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.methods[methodKey(service, method)] = methodRegistration{
		service:    service,
		method:     method,
		newRequest: newRequest,
		handler:    handler,
	}
	return nil
}

// Invoke 根据 V2 RpcRequestEnvelope 查找并执行对应的 Protobuf Handler。
func (r *ServiceRegistry) Invoke(ctx context.Context, env *v2pb.RpcRequestEnvelope) (proto.Message, error) {
	if env == nil {
		return nil, &errs.BadRequestError{Message: "V2 请求信封不能为空"}
	}
	r.mu.RLock()
	reg, ok := r.methods[methodKey(env.GetService(), env.GetMethod())]
	r.mu.RUnlock()
	if !ok {
		return nil, &errs.NotFoundError{
			Message: fmt.Sprintf("未找到 V2 Protobuf 方法: %s/%s", env.GetService(), env.GetMethod()),
		}
	}
	reqMsg := reg.newRequest()
	expectedType := string(reqMsg.ProtoReflect().Descriptor().FullName())
	if env.GetRequestType() != "" && env.GetRequestType() != expectedType {
		return nil, &errs.BadRequestError{
			Message: fmt.Sprintf("V2 请求类型不匹配: expected=%s, actual=%s", expectedType, env.GetRequestType()),
		}
	}
	if err := proto.Unmarshal(env.GetPayload(), reqMsg); err != nil {
		return nil, &errs.BadRequestError{
			Message: fmt.Sprintf("解析 V2 请求载荷失败: %v", err),
		}
	}
	resp, err := reg.handler(ctx, reqMsg)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, fmt.Errorf("V2 服务处理函数返回了 nil 响应")
	}
	return resp, nil
}

// Services 返回已注册的所有 V2 服务名集合。
func (r *ServiceRegistry) Services() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	seen := make(map[string]struct{})
	out := make([]string, 0)
	for _, reg := range r.methods {
		if _, dup := seen[reg.service]; !dup {
			seen[reg.service] = struct{}{}
			out = append(out, reg.service)
		}
	}
	return out
}

// Clear 清空注册表（用于测试）。
func (r *ServiceRegistry) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.methods = make(map[string]methodRegistration)
}

func normalize(v string) string {
	return strings.TrimSpace(strings.ToLower(v))
}

func containsNorm(list []string, expected string) bool {
	for _, v := range list {
		if normalize(v) == expected {
			return true
		}
	}
	return false
}

func appendUnique(list []string, val string) []string {
	if !containsNorm(list, val) {
		return append(list, val)
	}
	return list
}
