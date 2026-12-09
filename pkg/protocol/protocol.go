package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
	"strings"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol/v2pb"
	"go-rpc-neo/pkg/serializer"
)

const (
	// MessageHeaderLength 17 字节大端定长协议头。
	MessageHeaderLength = 17

	// MaxBodyLength 单条消息体上限 8 MiB，防止恶意或损坏帧导致 OOM。
	MaxBodyLength = 8 * 1024 * 1024

	// ProtocolMagic 协议魔数。
	ProtocolMagic byte = 0x1

	// ProtocolVersionV1 V1 可协商多序列化协议版本。
	ProtocolVersionV1 byte = 0x1

	// ProtocolVersionV2 V2 跨语言固定 Protobuf Binary 协议版本。
	ProtocolVersionV2 byte = 0x2

	// CodecProtobufBinaryID V2 固定载荷编码 ID（4）。
	CodecProtobufBinaryID byte = 4
)

// MessageType 消息类型枚举。
type MessageType byte

const (
	TypeRequest      MessageType = 0
	TypeResponse     MessageType = 1
	TypeHeartBeat    MessageType = 2
	TypeOthers       MessageType = 3
	TypeNegotiate    MessageType = 4
	TypeNegotiateAck MessageType = 5
)

func (t MessageType) Valid() bool {
	return t <= TypeNegotiateAck
}

// MessageStatus 消息状态枚举。
type MessageStatus byte

const (
	StatusOK               MessageStatus = 20
	StatusBadRequest       MessageStatus = 40
	StatusRateLimited      MessageStatus = 42
	StatusDeadlineExceeded MessageStatus = 43
	StatusServerDraining   MessageStatus = 44
	StatusBadResponse      MessageStatus = 50
)

// SerializerID V1 序列化器线协议 ID。
const (
	SerializerIDGob     byte = 0
	SerializerIDJSON    byte = 1
	SerializerIDMsgpack byte = 2
	SerializerIDCBOR    byte = 3
)

var serializerIDToName = map[byte]string{
	SerializerIDGob:     serializer.KeyGob,
	SerializerIDJSON:    serializer.KeyJSON,
	SerializerIDMsgpack: serializer.KeyMsgpack,
	SerializerIDCBOR:    serializer.KeyCBOR,
}

var serializerNameToID = map[string]byte{
	serializer.KeyGob:     SerializerIDGob,
	serializer.KeyJSON:    SerializerIDJSON,
	serializer.KeyMsgpack: SerializerIDMsgpack,
	serializer.KeyCBOR:    SerializerIDCBOR,
}

func SerializerNameByID(id byte) (string, bool) {
	name, ok := serializerIDToName[id]
	return name, ok
}

func SerializerIDByName(name string) (byte, bool) {
	id, ok := serializerNameToID[strings.TrimSpace(strings.ToLower(name))]
	return id, ok
}

func AllV1SerializerNames() []string {
	return []string{serializer.KeyGob, serializer.KeyJSON, serializer.KeyMsgpack, serializer.KeyCBOR}
}

// Header 17 字节大端协议头。
type Header struct {
	Magic      byte
	Version    byte
	Serializer byte
	Type       MessageType
	Status     MessageStatus
	RequestID  int64
	BodyLength uint32
}

// Message 协议消息封装。
type Message struct {
	Header Header
	Body   any
}

// Encode 将协议消息编码为完整网络字节帧（17 B 头 + Body）。
func Encode(msg *Message) ([]byte, error) {
	if msg == nil {
		return nil, fmt.Errorf("协议消息不能为空")
	}
	h := msg.Header
	if h.Magic == 0 {
		h.Magic = ProtocolMagic
	}
	if !h.Type.Valid() {
		return nil, fmt.Errorf("未知的消息类型: %d", h.Type)
	}

	var bodyBytes []byte
	var err error

	if h.Version == ProtocolVersionV2 {
		if h.Serializer != CodecProtobufBinaryID {
			return nil, fmt.Errorf("V2 仅支持 protobuf-binary codec (4), got=%d", h.Serializer)
		}
		if h.Type != TypeRequest && h.Type != TypeResponse {
			return nil, fmt.Errorf("V2 暂不支持消息类型: %d", h.Type)
		}
		pbMsg, ok := msg.Body.(proto.Message)
		if !ok {
			return nil, fmt.Errorf("V2 消息体必须是 proto.Message")
		}
		bodyBytes, err = proto.Marshal(pbMsg)
		if err != nil {
			return nil, fmt.Errorf("V2 Protobuf 编码失败: %w", err)
		}
	} else {
		switch h.Type {
		case TypeNegotiate:
			req, ok := msg.Body.(*NegotiationRequest)
			if !ok {
				return nil, fmt.Errorf("NEGOTIATE 消息体必须是 *NegotiationRequest")
			}
			bodyBytes, err = EncodeNegotiationRequest(req)
			if err != nil {
				return nil, err
			}
		case TypeNegotiateAck:
			resp, ok := msg.Body.(*NegotiationResponse)
			if !ok {
				return nil, fmt.Errorf("NEGOTIATE_ACK 消息体必须是 *NegotiationResponse")
			}
			bodyBytes, err = EncodeNegotiationResponse(resp)
			if err != nil {
				return nil, err
			}
		case TypeHeartBeat, TypeOthers:
			if b, ok := msg.Body.([]byte); ok {
				bodyBytes = b
			}
		case TypeRequest, TypeResponse:
			serName, ok := SerializerNameByID(h.Serializer)
			if !ok {
				return nil, fmt.Errorf("序列化协议 ID 不存在: %d", h.Serializer)
			}
			ser, err := serializer.Get(serName)
			if err != nil {
				return nil, err
			}
			if msg.Body != nil {
				bodyBytes, err = ser.Serialize(msg.Body)
				if err != nil {
					return nil, err
				}
			}
		default:
			return nil, fmt.Errorf("不支持的消息类型: %d", h.Type)
		}
	}

	if len(bodyBytes) > MaxBodyLength {
		return nil, fmt.Errorf("消息体超过最大限制 %d: actual=%d", MaxBodyLength, len(bodyBytes))
	}
	h.BodyLength = uint32(len(bodyBytes))

	frame := make([]byte, MessageHeaderLength+len(bodyBytes))
	frame[0] = h.Magic
	frame[1] = h.Version
	frame[2] = h.Serializer
	frame[3] = byte(h.Type)
	frame[4] = byte(h.Status)
	binary.BigEndian.PutUint64(frame[5:13], uint64(h.RequestID))
	binary.BigEndian.PutUint32(frame[13:17], h.BodyLength)
	copy(frame[17:], bodyBytes)
	return frame, nil
}

// Decode 将完整网络字节帧解码为协议消息。
func Decode(frame []byte) (*Message, error) {
	if len(frame) < MessageHeaderLength {
		return nil, fmt.Errorf("协议消息头不完整: len=%d", len(frame))
	}
	magic := frame[0]
	if magic != ProtocolMagic {
		return nil, fmt.Errorf("消息 magic 非法: %d", magic)
	}
	h := Header{
		Magic:      magic,
		Version:    frame[1],
		Serializer: frame[2],
		Type:       MessageType(frame[3]),
		Status:     MessageStatus(frame[4]),
		RequestID:  int64(binary.BigEndian.Uint64(frame[5:13])),
		BodyLength: binary.BigEndian.Uint32(frame[13:17]),
	}
	if h.BodyLength > MaxBodyLength {
		return nil, fmt.Errorf("消息体长度非法: %d", h.BodyLength)
	}
	expected := MessageHeaderLength + int(h.BodyLength)
	if len(frame) != expected {
		return nil, fmt.Errorf("协议消息长度不匹配: expected=%d, actual=%d", expected, len(frame))
	}
	if !h.Type.Valid() {
		return nil, fmt.Errorf("未知的消息类型: %d", h.Type)
	}

	bodyBytes := frame[MessageHeaderLength:]

	if h.Version == ProtocolVersionV2 {
		if h.Serializer != CodecProtobufBinaryID {
			return nil, fmt.Errorf("V2 仅支持 protobuf-binary codec (4), got=%d", h.Serializer)
		}
		switch h.Type {
		case TypeRequest:
			env := &v2pb.RpcRequestEnvelope{}
			if err := proto.Unmarshal(bodyBytes, env); err != nil {
				return nil, fmt.Errorf("解码 V2 RpcRequestEnvelope 失败: %w", err)
			}
			return &Message{Header: h, Body: env}, nil
		case TypeResponse:
			env := &v2pb.RpcResponseEnvelope{}
			if err := proto.Unmarshal(bodyBytes, env); err != nil {
				return nil, fmt.Errorf("解码 V2 RpcResponseEnvelope 失败: %w", err)
			}
			return &Message{Header: h, Body: env}, nil
		default:
			return nil, fmt.Errorf("V2 暂不支持消息类型: %d", h.Type)
		}
	}

	switch h.Type {
	case TypeNegotiate:
		req, err := DecodeNegotiationRequest(bodyBytes)
		if err != nil {
			return nil, err
		}
		return &Message{Header: h, Body: req}, nil
	case TypeNegotiateAck:
		resp, err := DecodeNegotiationResponse(bodyBytes)
		if err != nil {
			return nil, err
		}
		return &Message{Header: h, Body: resp}, nil
	case TypeHeartBeat, TypeOthers:
		cp := make([]byte, len(bodyBytes))
		copy(cp, bodyBytes)
		return &Message{Header: h, Body: cp}, nil
	case TypeRequest:
		serName, ok := SerializerNameByID(h.Serializer)
		if !ok {
			return nil, fmt.Errorf("序列化协议 ID 不存在: %d", h.Serializer)
		}
		ser, err := serializer.Get(serName)
		if err != nil {
			return nil, err
		}
		req := &model.RpcRequest{}
		if err := ser.Deserialize(bodyBytes, req); err != nil {
			return nil, fmt.Errorf("反序列化 V1 RpcRequest 失败: %w", err)
		}
		return &Message{Header: h, Body: req}, nil
	case TypeResponse:
		serName, ok := SerializerNameByID(h.Serializer)
		if !ok {
			return nil, fmt.Errorf("序列化协议 ID 不存在: %d", h.Serializer)
		}
		ser, err := serializer.Get(serName)
		if err != nil {
			return nil, err
		}
		resp := &model.RpcResponse{}
		if err := ser.Deserialize(bodyBytes, resp); err != nil {
			return nil, fmt.Errorf("反序列化 V1 RpcResponse 失败: %w", err)
		}
		return &Message{Header: h, Body: resp}, nil
	default:
		return nil, fmt.Errorf("不支持的消息类型: %d", h.Type)
	}
}

// ReadFrame 从 TCP 流中精确读取一条完整协议帧，处理粘包和半包。
func ReadFrame(r io.Reader) ([]byte, error) {
	var headerBuf [MessageHeaderLength]byte
	if _, err := io.ReadFull(r, headerBuf[:]); err != nil {
		return nil, err
	}
	if headerBuf[0] != ProtocolMagic {
		return nil, fmt.Errorf("消息 magic 非法: %d", headerBuf[0])
	}
	bodyLen := binary.BigEndian.Uint32(headerBuf[13:17])
	if bodyLen > MaxBodyLength {
		return nil, fmt.Errorf("消息体长度超过上限 %d: actual=%d", MaxBodyLength, bodyLen)
	}
	frame := make([]byte, MessageHeaderLength+int(bodyLen))
	copy(frame[:MessageHeaderLength], headerBuf[:])
	if bodyLen > 0 {
		if _, err := io.ReadFull(r, frame[MessageHeaderLength:]); err != nil {
			return nil, err
		}
	}
	return frame, nil
}
