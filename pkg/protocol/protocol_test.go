package protocol_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/protocol/v2pb"
	"go-rpc-neo/pkg/serializer"
)

type byteAtATimeReader struct {
	data []byte
	pos  int
}

func (r *byteAtATimeReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	p[0] = r.data[r.pos]
	r.pos++
	return 1, nil
}

func TestV1EncodeDecodeAllSerializers(t *testing.T) {
	codecs := []struct {
		name string
		id   byte
	}{
		{serializer.KeyGob, protocol.SerializerIDGob},
		{serializer.KeyJSON, protocol.SerializerIDJSON},
		{serializer.KeyMsgpack, protocol.SerializerIDMsgpack},
		{serializer.KeyCBOR, protocol.SerializerIDCBOR},
	}

	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			req := &model.RpcRequest{
				ServiceName:         "userService",
				MethodName:          "GetUser",
				Args:                []any{"alice"},
				ServiceVersion:      "1.0",
				DeadlineEpochMillis: 1700000000000,
				Idempotent:          true,
			}
			msg := &protocol.Message{
				Header: protocol.Header{
					Magic:      protocol.ProtocolMagic,
					Version:    protocol.ProtocolVersionV1,
					Serializer: tc.id,
					Type:       protocol.TypeRequest,
					Status:     protocol.StatusOK,
					RequestID:  123456789012345,
				},
				Body: req,
			}
			frame, err := protocol.Encode(msg)
			if err != nil {
				t.Fatalf("Encode(%s) failed: %v", tc.name, err)
			}
			if frame[0] != protocol.ProtocolMagic || frame[1] != protocol.ProtocolVersionV1 || frame[2] != tc.id {
				t.Fatalf("unexpected header prefix: %v", frame[:5])
			}
			if int64(binary.BigEndian.Uint64(frame[5:13])) != 123456789012345 {
				t.Fatalf("requestId big-endian mismatch")
			}
			decoded, err := protocol.Decode(frame)
			if err != nil {
				t.Fatalf("Decode(%s) failed: %v", tc.name, err)
			}
			got, ok := decoded.Body.(*model.RpcRequest)
			if !ok {
				t.Fatalf("expected *model.RpcRequest, got %T", decoded.Body)
			}
			if got.ServiceName != req.ServiceName || got.MethodName != req.MethodName || !got.Idempotent {
				t.Fatalf("decoded request mismatch: %+v", got)
			}
		})
	}
}

func TestV2WireCompatibilityAndStickyHalfPackets(t *testing.T) {
	env1 := &v2pb.RpcRequestEnvelope{
		Service:       "wheel.rpc.example.v2.UserService",
		Method:        "GetUser",
		RequestType:   "wheel.rpc.example.v2.GetUserRequest",
		Payload:       []byte("hello-v2"),
		SchemaVersion: v2.SchemaVersionV1,
		Attachments:   map[string]string{v2.DeadlineAttachmentKey: "1800000000000"},
	}
	f1, err := protocol.Encode(&protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV2,
			Serializer: protocol.CodecProtobufBinaryID,
			Type:       protocol.TypeRequest,
			Status:     protocol.StatusOK,
			RequestID:  42,
		},
		Body: env1,
	})
	if err != nil {
		t.Fatalf("encode V2 frame 1 failed: %v", err)
	}

	env2 := &v2pb.RpcResponseEnvelope{
		Status:        v2pb.RpcResponseEnvelope_OK,
		Message:       "ok",
		ResponseType:  "wheel.rpc.example.v2.GetUserResponse",
		Payload:       []byte("resp-v2"),
		SchemaVersion: v2.SchemaVersionV1,
	}
	f2, err := protocol.Encode(&protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV2,
			Serializer: protocol.CodecProtobufBinaryID,
			Type:       protocol.TypeResponse,
			Status:     protocol.StatusOK,
			RequestID:  42,
		},
		Body: env2,
	})
	if err != nil {
		t.Fatalf("encode V2 frame 2 failed: %v", err)
	}

	// 模拟粘包 + 极端 1 字节半包读取
	combined := append(append([]byte{}, f1...), f2...)
	r := &byteAtATimeReader{data: combined}

	read1, err := protocol.ReadFrame(r)
	if err != nil || !bytes.Equal(read1, f1) {
		t.Fatalf("ReadFrame 1 failed: err=%v", err)
	}
	read2, err := protocol.ReadFrame(r)
	if err != nil || !bytes.Equal(read2, f2) {
		t.Fatalf("ReadFrame 2 failed: err=%v", err)
	}

	dec2, err := protocol.Decode(read2)
	if err != nil {
		t.Fatalf("decode V2 resp failed: %v", err)
	}
	gotEnv := dec2.Body.(*v2pb.RpcResponseEnvelope)
	if gotEnv.GetStatus() != v2pb.RpcResponseEnvelope_OK || string(gotEnv.GetPayload()) != "resp-v2" {
		t.Fatalf("unexpected V2 response envelope: %+v", gotEnv)
	}
}

func TestNegotiationCodecAndCompatibility(t *testing.T) {
	req := &protocol.NegotiationRequest{
		ProtocolVersions: []byte{1},
		Serializers:      []byte{protocol.SerializerIDMsgpack, protocol.SerializerIDJSON},
	}
	b, err := protocol.EncodeNegotiationRequest(req)
	if err != nil {
		t.Fatalf("encode neg req failed: %v", err)
	}
	gotReq, err := protocol.DecodeNegotiationRequest(b)
	if err != nil || !bytes.Equal(gotReq.ProtocolVersions, req.ProtocolVersions) || !bytes.Equal(gotReq.Serializers, req.Serializers) {
		t.Fatalf("decode neg req mismatch: %+v, err=%v", gotReq, err)
	}

	resp := &protocol.NegotiationResponse{
		Accepted:        true,
		ProtocolVersion: 1,
		Serializer:      protocol.SerializerIDJSON,
		Message:         "negotiated",
	}
	rb, err := protocol.EncodeNegotiationResponse(resp)
	if err != nil {
		t.Fatalf("encode neg resp failed: %v", err)
	}
	gotResp, err := protocol.DecodeNegotiationResponse(rb)
	if err != nil || !gotResp.Accepted || gotResp.Serializer != protocol.SerializerIDJSON || gotResp.Message != "negotiated" {
		t.Fatalf("decode neg resp mismatch: %+v, err=%v", gotResp, err)
	}

	cfg := config.DefaultConfig()
	cfg.Serializer = "json"
	cfg.SupportedSerializers = []string{"json", "cbor"}

	// 无元数据旧节点应走滚动升级兼容路径
	legacyMeta := &model.ServiceMetaInfo{ServiceName: "svc", ServiceHost: "127.0.0.1", ServicePort: 8080}
	if !protocol.IsV1Compatible(cfg, legacyMeta) {
		t.Fatalf("legacy provider should be optimistically compatible")
	}
	// 无交集的新节点应被过滤
	incompatMeta := &model.ServiceMetaInfo{
		ServiceName:               "svc",
		SupportedSerializers:      []string{"gob"},
		SupportedProtocolVersions: []byte{1},
	}
	if protocol.IsV1Compatible(cfg, incompatMeta) {
		t.Fatalf("incompatible provider should be filtered out")
	}
}
