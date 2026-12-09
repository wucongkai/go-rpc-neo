package serializer

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"

	"github.com/fxamacker/cbor/v2"
	"github.com/vmihailenco/msgpack/v5"

	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/spi"
)

const (
	KeyGob     = "gob"
	KeyJSON    = "json"
	KeyMsgpack = "msgpack"
	KeyCBOR    = "cbor"
)

// Serializer V1 编解码接口。
type Serializer interface {
	Serialize(v any) ([]byte, error)
	Deserialize(data []byte, target any) error
}

// Registry 全局序列化器 SPI 注册表（支持自定义覆盖内置）。
var Registry = spi.NewRegistry[Serializer]("Serializer")

func init() {
	// 预注册 gob 常用接口载荷类型
	gob.Register(map[string]any{})
	gob.Register([]any{})
	gob.Register(model.RpcRequest{})
	gob.Register(model.RpcResponse{})

	Registry.RegisterBuiltin(KeyGob, func() Serializer { return &GobSerializer{} })
	Registry.RegisterBuiltin(KeyJSON, func() Serializer { return &JSONSerializer{} })
	Registry.RegisterBuiltin(KeyMsgpack, func() Serializer { return &MsgpackSerializer{} })
	Registry.RegisterBuiltin(KeyCBOR, func() Serializer { return &CBORSerializer{} })
}

// RegisterGobType 为 Gob 序列化注册自定义业务类型。
func RegisterGobType(v any) {
	gob.Register(v)
}

// Get 获取指定名称的序列化器单例。
func Get(name string) (Serializer, error) {
	return Registry.Get(name)
}

// JSONSerializer 基于标准库 encoding/json（ID=1）。
type JSONSerializer struct{}

func (s *JSONSerializer) Serialize(v any) ([]byte, error) {
	return json.Marshal(v)
}

func (s *JSONSerializer) Deserialize(data []byte, target any) error {
	if len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, target)
}

// GobSerializer 基于 Go 标准库 encoding/gob（ID=0）。
type GobSerializer struct{}

func (s *GobSerializer) Serialize(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, fmt.Errorf("gob encode failed: %w", err)
	}
	return buf.Bytes(), nil
}

func (s *GobSerializer) Deserialize(data []byte, target any) error {
	if len(data) == 0 {
		return nil
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(target); err != nil {
		return fmt.Errorf("gob decode failed: %w", err)
	}
	return nil
}

// MsgpackSerializer 高性能紧凑二进制序列化（ID=2）。
type MsgpackSerializer struct{}

func (s *MsgpackSerializer) Serialize(v any) ([]byte, error) {
	return msgpack.Marshal(v)
}

func (s *MsgpackSerializer) Deserialize(data []byte, target any) error {
	if len(data) == 0 {
		return nil
	}
	return msgpack.Unmarshal(data, target)
}

// CBORSerializer RFC 8949 标准二进制序列化（ID=3）。
type CBORSerializer struct{}

func (s *CBORSerializer) Serialize(v any) ([]byte, error) {
	return cbor.Marshal(v)
}

func (s *CBORSerializer) Deserialize(data []byte, target any) error {
	if len(data) == 0 {
		return nil
	}
	return cbor.Unmarshal(data, target)
}
