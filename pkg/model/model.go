package model

import (
	"fmt"
	"strings"
)

const (
	DefaultServiceVersion = "1.0"
	DefaultServiceGroup   = "default"
)

// ServiceMetaInfo 描述注册中心中的服务实例元信息及 V1/V2 协议能力。
type ServiceMetaInfo struct {
	ServiceName    string `json:"serviceName"`
	ServiceVersion string `json:"serviceVersion"`
	ServiceHost    string `json:"serviceHost"`
	ServicePort    int    `json:"servicePort"`
	ServiceGroup   string `json:"serviceGroup,omitempty"`

	// V1 能力声明
	SupportedSerializers      []string `json:"supportedSerializers,omitempty"`
	SupportedProtocolVersions []byte   `json:"supportedProtocolVersions,omitempty"`

	// V1/V2 通用跨语言能力声明
	SupportedWireProtocols  []string `json:"supportedWireProtocols,omitempty"`
	SupportedSchemas        []string `json:"supportedSchemas,omitempty"`
	SupportedSchemaVersions []string `json:"supportedSchemaVersions,omitempty"`
	SupportedPayloadCodecs  []string `json:"supportedPayloadCodecs,omitempty"`
}

func (m *ServiceMetaInfo) NormalizedVersion() string {
	if m == nil || strings.TrimSpace(m.ServiceVersion) == "" {
		return DefaultServiceVersion
	}
	return m.ServiceVersion
}

// ServiceKey 返回服务键名: serviceName:serviceVersion
func (m *ServiceMetaInfo) ServiceKey() string {
	return fmt.Sprintf("%s:%s", m.ServiceName, m.NormalizedVersion())
}

// ServiceNodeKey 返回服务实例节点键名: serviceName:serviceVersion/host:port
func (m *ServiceMetaInfo) ServiceNodeKey() string {
	return fmt.Sprintf("%s/%s:%d", m.ServiceKey(), m.ServiceHost, m.ServicePort)
}

// Address 返回 host:port
func (m *ServiceMetaInfo) Address() string {
	return fmt.Sprintf("%s:%d", m.ServiceHost, m.ServicePort)
}

// Clone 返回元信息的深拷贝，避免并发读写 slice。
func (m *ServiceMetaInfo) Clone() *ServiceMetaInfo {
	if m == nil {
		return nil
	}
	cp := *m
	cp.SupportedSerializers = append([]string(nil), m.SupportedSerializers...)
	cp.SupportedProtocolVersions = append([]byte(nil), m.SupportedProtocolVersions...)
	cp.SupportedWireProtocols = append([]string(nil), m.SupportedWireProtocols...)
	cp.SupportedSchemas = append([]string(nil), m.SupportedSchemas...)
	cp.SupportedSchemaVersions = append([]string(nil), m.SupportedSchemaVersions...)
	cp.SupportedPayloadCodecs = append([]string(nil), m.SupportedPayloadCodecs...)
	return &cp
}

// RpcRequest 表示 V1 通用 RPC 请求。
type RpcRequest struct {
	ServiceName         string   `json:"serviceName"`
	MethodName          string   `json:"methodName"`
	ParameterTypes      []string `json:"parameterTypes,omitempty"`
	Args                []any    `json:"args,omitempty"`
	ServiceVersion      string   `json:"serviceVersion"`
	DeadlineEpochMillis int64    `json:"deadlineEpochMillis,omitempty"`
	Idempotent          bool     `json:"idempotent,omitempty"`
}

// RpcResponse 表示 V1 通用 RPC 响应。
type RpcResponse struct {
	Data      any    `json:"data,omitempty"`
	DataType  string `json:"dataType,omitempty"`
	Message   string `json:"message,omitempty"`
	Exception string `json:"exception,omitempty"`
}
