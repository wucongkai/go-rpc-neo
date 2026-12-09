package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"

	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/model"
)

// V1HandlerFunc V1 函数式方法处理器。
type V1HandlerFunc func(ctx context.Context, args []any) (any, error)

type v1ServiceEntry struct {
	name     string
	impl     any
	implVal  reflect.Value
	handlers map[string]V1HandlerFunc
}

// V1ServiceRegistry 管理 V1 协议的本地服务实现（支持 Go 结构体反射调用与函数式注册）。
type V1ServiceRegistry struct {
	mu       sync.RWMutex
	services map[string]*v1ServiceEntry
}

func NewV1ServiceRegistry() *V1ServiceRegistry {
	return &V1ServiceRegistry{
		services: make(map[string]*v1ServiceEntry),
	}
}

var DefaultV1Registry = NewV1ServiceRegistry()

// RegisterService 注册一个 Go 结构体/接口实现，自动通过反射暴露其导出方法。
func (r *V1ServiceRegistry) RegisterService(serviceName string, impl any) error {
	if strings.TrimSpace(serviceName) == "" || impl == nil {
		return fmt.Errorf("serviceName 和 impl 不能为空")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.services[serviceName]
	if !ok {
		entry = &v1ServiceEntry{
			name:     serviceName,
			handlers: make(map[string]V1HandlerFunc),
		}
		r.services[serviceName] = entry
	}
	entry.impl = impl
	entry.implVal = reflect.ValueOf(impl)
	return nil
}

// RegisterMethod 注册单个 V1 方法处理函数（零反射开销，适合高频基准与灵活场景）。
func (r *V1ServiceRegistry) RegisterMethod(serviceName, methodName string, fn V1HandlerFunc) error {
	if strings.TrimSpace(serviceName) == "" || strings.TrimSpace(methodName) == "" || fn == nil {
		return fmt.Errorf("serviceName, methodName 和 fn 不能为空")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.services[serviceName]
	if !ok {
		entry = &v1ServiceEntry{
			name:     serviceName,
			handlers: make(map[string]V1HandlerFunc),
		}
		r.services[serviceName] = entry
	}
	entry.handlers[methodName] = fn
	return nil
}

// Invoke 调用已注册的 V1 服务方法。
func (r *V1ServiceRegistry) Invoke(ctx context.Context, req *model.RpcRequest) (*model.RpcResponse, error) {
	if req == nil {
		return nil, &errs.BadRequestError{Message: "V1 请求不能为空"}
	}
	r.mu.RLock()
	entry, ok := r.services[req.ServiceName]
	if !ok {
		r.mu.RUnlock()
		return nil, &errs.NotFoundError{Message: fmt.Sprintf("未找到 V1 服务: %s", req.ServiceName)}
	}
	fn := entry.handlers[req.MethodName]
	implVal := entry.implVal
	r.mu.RUnlock()

	if fn != nil {
		data, err := fn(ctx, req.Args)
		if err != nil {
			return nil, err
		}
		return &model.RpcResponse{
			Data:     data,
			DataType: typeNameOf(data),
			Message:  "ok",
		}, nil
	}

	if !implVal.IsValid() {
		return nil, &errs.NotFoundError{Message: fmt.Sprintf("未找到 V1 方法: %s#%s", req.ServiceName, req.MethodName)}
	}

	method := implVal.MethodByName(req.MethodName)
	if !method.IsValid() {
		// 支持小驼峰方法名自动首字母大写查找 Go 导出方法
		if len(req.MethodName) > 0 {
			exported := strings.ToUpper(req.MethodName[:1]) + req.MethodName[1:]
			method = implVal.MethodByName(exported)
		}
	}
	if !method.IsValid() {
		return nil, &errs.NotFoundError{Message: fmt.Sprintf("未找到 V1 方法: %s#%s", req.ServiceName, req.MethodName)}
	}

	return invokeReflectedMethod(ctx, method, req.Args)
}

func invokeReflectedMethod(ctx context.Context, method reflect.Value, args []any) (*model.RpcResponse, error) {
	mt := method.Type()
	numIn := mt.NumIn()
	argOffset := 0
	inVals := make([]reflect.Value, numIn)

	ctxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	if numIn > 0 && mt.In(0).Implements(ctxType) {
		if ctx == nil {
			ctx = context.Background()
		}
		inVals[0] = reflect.ValueOf(ctx)
		argOffset = 1
	}

	expectedArgs := numIn - argOffset
	if len(args) != expectedArgs {
		return nil, &errs.BadRequestError{
			Message: fmt.Sprintf("方法参数数量不匹配: expected=%d, actual=%d", expectedArgs, len(args)),
		}
	}

	for i := 0; i < expectedArgs; i++ {
		targetType := mt.In(i + argOffset)
		converted, err := convertArg(args[i], targetType)
		if err != nil {
			return nil, &errs.BadRequestError{Message: fmt.Sprintf("第 %d 个参数类型转换失败: %v", i, err)}
		}
		inVals[i+argOffset] = converted
	}

	outs := method.Call(inVals)
	var data any
	var callErr error
	errType := reflect.TypeOf((*error)(nil)).Elem()
	switch len(outs) {
	case 0:
	case 1:
		if mt.Out(0).Implements(errType) {
			if !outs[0].IsNil() {
				callErr = outs[0].Interface().(error)
			}
		} else {
			data = outs[0].Interface()
		}
	case 2:
		data = outs[0].Interface()
		if mt.Out(1).Implements(errType) && !outs[1].IsNil() {
			callErr = outs[1].Interface().(error)
		}
	default:
		data = outs[0].Interface()
	}

	if callErr != nil {
		return nil, callErr
	}
	return &model.RpcResponse{
		Data:     data,
		DataType: typeNameOf(data),
		Message:  "ok",
	}, nil
}

func convertArg(val any, targetType reflect.Type) (reflect.Value, error) {
	if val == nil {
		return reflect.Zero(targetType), nil
	}
	rv := reflect.ValueOf(val)
	if rv.Type().AssignableTo(targetType) {
		return rv, nil
	}
	if rv.Type().ConvertibleTo(targetType) && targetType.Kind() != reflect.String {
		return rv.Convert(targetType), nil
	}
	// JSON/Msgpack/CBOR 反序列化到 any 后常见 map[string]any 或 float64，通过 JSON 桥接转换到目标 Go 类型
	raw, err := json.Marshal(val)
	if err != nil {
		return reflect.Value{}, err
	}
	ptr := reflect.New(targetType)
	if err := json.Unmarshal(raw, ptr.Interface()); err != nil {
		return reflect.Value{}, err
	}
	return ptr.Elem(), nil
}

func typeNameOf(v any) string {
	if v == nil {
		return ""
	}
	return reflect.TypeOf(v).String()
}

func (r *V1ServiceRegistry) Services() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.services))
	for k := range r.services {
		out = append(out, k)
	}
	return out
}

func (r *V1ServiceRegistry) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.services = make(map[string]*v1ServiceEntry)
}
