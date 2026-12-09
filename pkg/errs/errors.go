package errs

import (
	"errors"
	"fmt"
)

// RateLimitExceededError 表示消费端或提供端触发令牌桶限流。
type RateLimitExceededError struct {
	Message string
}

func (e *RateLimitExceededError) Error() string {
	if e.Message == "" {
		return "RPC rate limit exceeded"
	}
	return e.Message
}

// DeadlineExceededError 表示请求绝对 Deadline 已到期。
type DeadlineExceededError struct {
	Message string
}

func (e *DeadlineExceededError) Error() string {
	if e.Message == "" {
		return "RPC deadline exceeded"
	}
	return e.Message
}

// ServerDrainingError 表示服务端进入优雅下线第三阶段（排空期），引导消费端切换健康实例。
type ServerDrainingError struct {
	Message string
}

func (e *ServerDrainingError) Error() string {
	if e.Message == "" {
		return "RPC server is draining"
	}
	return e.Message
}

// IoBackpressureError 表示连接写队列达到高水位触发背压快速失败。
type IoBackpressureError struct {
	Message string
}

func (e *IoBackpressureError) Error() string {
	if e.Message == "" {
		return "RPC I/O write queue backpressure"
	}
	return e.Message
}

// CircuitBreakerOpenError 表示目标实例已熔断或无可用健康实例。
type CircuitBreakerOpenError struct {
	Message string
	Cause   error
}

func (e *CircuitBreakerOpenError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	if e.Message == "" {
		return "circuit breaker is open"
	}
	return e.Message
}

func (e *CircuitBreakerOpenError) Unwrap() error {
	return e.Cause
}

// ProtocolNegotiationError 表示 V1 连接能力协商或协议兼容性校验失败。
type ProtocolNegotiationError struct {
	Message string
	Cause   error
}

func (e *ProtocolNegotiationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	if e.Message == "" {
		return "protocol negotiation failed"
	}
	return e.Message
}

func (e *ProtocolNegotiationError) Unwrap() error {
	return e.Cause
}

// ProtobufRpcError 表示 V2 Protobuf 服务端返回的非 OK 状态错误。
type ProtobufRpcError struct {
	Status  int32
	Message string
}

func (e *ProtobufRpcError) Error() string {
	return fmt.Sprintf("protobuf RPC failed (status=%d): %s", e.Status, e.Message)
}

// NotFoundError 表示未找到对应的服务或方法。
type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string {
	return e.Message
}

// BadRequestError 表示请求参数或协议字段非法。
type BadRequestError struct {
	Message string
}

func (e *BadRequestError) Error() string {
	return e.Message
}

func IsRateLimited(err error) bool {
	var target *RateLimitExceededError
	return errors.As(err, &target)
}

func IsDeadlineExceeded(err error) bool {
	var target *DeadlineExceededError
	return errors.As(err, &target)
}

func IsServerDraining(err error) bool {
	var target *ServerDrainingError
	return errors.As(err, &target)
}

func IsIoBackpressure(err error) bool {
	var target *IoBackpressureError
	return errors.As(err, &target)
}

func IsCircuitBreakerOpen(err error) bool {
	var target *CircuitBreakerOpenError
	return errors.As(err, &target)
}

func IsProtocolNegotiation(err error) bool {
	var target *ProtocolNegotiationError
	return errors.As(err, &target)
}

func IsNotFound(err error) bool {
	var target *NotFoundError
	return errors.As(err, &target)
}

func IsBadRequest(err error) bool {
	var target *BadRequestError
	return errors.As(err, &target)
}

// ShouldIgnoreForCircuitBreaker 判断异常是否不代表业务实例故障，从而不计入熔断失败率。
func ShouldIgnoreForCircuitBreaker(err error) bool {
	return IsProtocolNegotiation(err) ||
		IsRateLimited(err) ||
		IsIoBackpressure(err) ||
		IsServerDraining(err) ||
		IsDeadlineExceeded(err)
}

// ShouldReselectInstance 判断负载均衡器是否应剔除当前实例并立即重新选址。
func ShouldReselectInstance(err error) bool {
	return IsProtocolNegotiation(err) ||
		IsCircuitBreakerOpen(err) ||
		IsIoBackpressure(err) ||
		IsServerDraining(err)
}

// ShouldSkipSameInstanceRetry 判断重试过滤器是否应跳过同实例原地重试。
func ShouldSkipSameInstanceRetry(err error) bool {
	return IsProtocolNegotiation(err) ||
		IsCircuitBreakerOpen(err) ||
		IsDeadlineExceeded(err) ||
		IsRateLimited(err) ||
		IsIoBackpressure(err) ||
		IsServerDraining(err)
}
