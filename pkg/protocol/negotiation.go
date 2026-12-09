package protocol

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
)

// NegotiationRequest V1 建连能力协商请求。
// 二进制格式：versionCount(1) + versions(N) + serializerCount(1) + serializers(N)
type NegotiationRequest struct {
	ProtocolVersions []byte
	Serializers      []byte
}

// NegotiationResponse V1 建连能力协商响应。
// 二进制格式：accepted(1) + version(1) + serializer(1) + messageLength(2) + UTF-8 message
type NegotiationResponse struct {
	Accepted        bool
	ProtocolVersion byte
	Serializer      byte
	Message         string
}

func EncodeNegotiationRequest(req *NegotiationRequest) ([]byte, error) {
	var versions, serializers []byte
	if req != nil {
		versions = req.ProtocolVersions
		serializers = req.Serializers
	}
	if len(versions) > 0xff {
		return nil, fmt.Errorf("protocolVersions 数量不能超过 255")
	}
	if len(serializers) > 0xff {
		return nil, fmt.Errorf("serializers 数量不能超过 255")
	}
	buf := make([]byte, 0, 2+len(versions)+len(serializers))
	buf = append(buf, byte(len(versions)))
	buf = append(buf, versions...)
	buf = append(buf, byte(len(serializers)))
	buf = append(buf, serializers...)
	return buf, nil
}

func DecodeNegotiationRequest(data []byte) (*NegotiationRequest, error) {
	if len(data) < 1 {
		return nil, fmt.Errorf("协商请求长度非法")
	}
	offset := 0
	versionCount := int(data[offset])
	offset++
	if offset+versionCount+1 > len(data) {
		return nil, fmt.Errorf("协商请求长度非法")
	}
	versions := make([]byte, versionCount)
	copy(versions, data[offset:offset+versionCount])
	offset += versionCount

	serializerCount := int(data[offset])
	offset++
	if offset+serializerCount != len(data) {
		return nil, fmt.Errorf("协商请求长度非法或包含多余字节")
	}
	serializers := make([]byte, serializerCount)
	copy(serializers, data[offset:offset+serializerCount])
	return &NegotiationRequest{
		ProtocolVersions: versions,
		Serializers:      serializers,
	}, nil
}

func EncodeNegotiationResponse(resp *NegotiationResponse) ([]byte, error) {
	if resp == nil {
		return nil, fmt.Errorf("协商响应不能为空")
	}
	msgBytes := []byte(resp.Message)
	if len(msgBytes) > 0xffff {
		return nil, fmt.Errorf("协商响应信息过长: %d", len(msgBytes))
	}
	buf := make([]byte, 5+len(msgBytes))
	if resp.Accepted {
		buf[0] = 1
	} else {
		buf[0] = 0
	}
	buf[1] = resp.ProtocolVersion
	buf[2] = resp.Serializer
	binary.BigEndian.PutUint16(buf[3:5], uint16(len(msgBytes)))
	copy(buf[5:], msgBytes)
	return buf, nil
}

func DecodeNegotiationResponse(data []byte) (*NegotiationResponse, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("协商响应长度非法")
	}
	accepted := data[0] == 1
	version := data[1]
	serializerID := data[2]
	msgLen := int(binary.BigEndian.Uint16(data[3:5]))
	if 5+msgLen != len(data) {
		return nil, fmt.Errorf("协商响应长度非法")
	}
	return &NegotiationResponse{
		Accepted:        accepted,
		ProtocolVersion: version,
		Serializer:      serializerID,
		Message:         string(data[5 : 5+msgLen]),
	}, nil
}

// --- 能力协商逻辑（注册中心预筛选与 TCP 握手共用） ---

func normalizeSerializer(val string) string {
	n := strings.TrimSpace(strings.ToLower(val))
	if _, ok := SerializerIDByName(n); !ok {
		return ""
	}
	return n
}

func GetSupportedSerializers(cfg *config.RpcConfig) ([]string, error) {
	var configured []string
	if cfg != nil {
		configured = cfg.SupportedSerializers
	}
	seen := make(map[string]struct{})
	result := make([]string, 0, len(configured))
	for _, v := range configured {
		s := normalizeSerializer(v)
		if s != "" {
			if _, dup := seen[s]; !dup {
				seen[s] = struct{}{}
				result = append(result, s)
			}
		}
	}
	if len(result) == 0 {
		if len(configured) > 0 {
			return nil, fmt.Errorf("配置的序列化方式均不受当前协议支持: %v", configured)
		}
		return AllV1SerializerNames(), nil
	}
	return result, nil
}

func GetClientPreferredSerializers(cfg *config.RpcConfig) ([]string, error) {
	supported, err := GetSupportedSerializers(cfg)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(supported))
	ordered := make([]string, 0, len(supported))
	if cfg != nil {
		pref := normalizeSerializer(cfg.Serializer)
		if pref != "" && containsString(supported, pref) {
			seen[pref] = struct{}{}
			ordered = append(ordered, pref)
		}
	}
	for _, s := range supported {
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			ordered = append(ordered, s)
		}
	}
	return ordered, nil
}

func GetSupportedProtocolVersions(cfg *config.RpcConfig) ([]byte, error) {
	var configured []byte
	if cfg != nil {
		configured = cfg.SupportedProtocolVersions
	}
	seen := make(map[byte]struct{})
	versions := make([]byte, 0, len(configured))
	for _, v := range configured {
		// version=2 专用于固定 Protobuf 的 V2 链路，不参与 V1 序列化握手。
		if v != 0 && v != ProtocolVersionV2 {
			if _, dup := seen[v]; !dup {
				seen[v] = struct{}{}
				versions = append(versions, v)
			}
		}
	}
	if len(versions) == 0 {
		if len(configured) > 0 {
			return nil, fmt.Errorf("V1 握手不能使用为 Protobuf 保留的协议版本 2")
		}
		versions = append(versions, ProtocolVersionV1)
	}
	return versions, nil
}

func GetCommonSerializers(clientPrefs, providerSupported []string) []string {
	if len(clientPrefs) == 0 {
		return nil
	}
	providerSet := make(map[string]struct{}, len(providerSupported))
	for _, v := range providerSupported {
		if s := normalizeSerializer(v); s != "" {
			providerSet[s] = struct{}{}
		}
	}
	// 滚动升级兼容：无能力元数据的旧实例先乐观兼容。
	legacyProvider := len(providerSet) == 0
	seen := make(map[string]struct{})
	result := make([]string, 0)
	for _, v := range clientPrefs {
		s := normalizeSerializer(v)
		if s == "" {
			continue
		}
		if _, ok := providerSet[s]; legacyProvider || ok {
			if _, dup := seen[s]; !dup {
				seen[s] = struct{}{}
				result = append(result, s)
			}
		}
	}
	return result
}

func GetCommonProtocolVersions(clientPrefs, providerSupported []byte) []byte {
	if len(clientPrefs) == 0 {
		return nil
	}
	providerSet := make(map[byte]struct{}, len(providerSupported))
	for _, v := range providerSupported {
		if v != 0 {
			providerSet[v] = struct{}{}
		}
	}
	legacyProvider := len(providerSet) == 0
	seen := make(map[byte]struct{})
	result := make([]byte, 0)
	for _, v := range clientPrefs {
		if v == 0 {
			continue
		}
		if _, ok := providerSet[v]; legacyProvider || ok {
			if _, dup := seen[v]; !dup {
				seen[v] = struct{}{}
				result = append(result, v)
			}
		}
	}
	return result
}

func IsV1Compatible(clientCfg *config.RpcConfig, provider *model.ServiceMetaInfo) bool {
	if provider == nil {
		return false
	}
	prefs, err := GetClientPreferredSerializers(clientCfg)
	if err != nil {
		return false
	}
	vers, err := GetSupportedProtocolVersions(clientCfg)
	if err != nil {
		return false
	}
	return len(GetCommonSerializers(prefs, provider.SupportedSerializers)) > 0 &&
		len(GetCommonProtocolVersions(vers, provider.SupportedProtocolVersions)) > 0
}

func ApplyV1ProviderCapabilities(meta *model.ServiceMetaInfo, cfg *config.RpcConfig) error {
	if meta == nil {
		return nil
	}
	sers, err := GetSupportedSerializers(cfg)
	if err != nil {
		return err
	}
	vers, err := GetSupportedProtocolVersions(cfg)
	if err != nil {
		return err
	}
	meta.SupportedSerializers = sers
	meta.SupportedProtocolVersions = vers
	meta.SupportedWireProtocols = appendUnique(meta.SupportedWireProtocols, "wheel-rpc-v1")
	meta.SupportedSchemas = appendUnique(meta.SupportedSchemas, "go")
	for _, s := range sers {
		meta.SupportedPayloadCodecs = appendUnique(meta.SupportedPayloadCodecs, s)
	}
	return nil
}

func ToSerializerIDs(names []string) []byte {
	seen := make(map[byte]struct{}, len(names))
	res := make([]byte, 0, len(names))
	for _, name := range names {
		if id, ok := SerializerIDByName(name); ok {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				res = append(res, id)
			}
		}
	}
	return res
}

func SelectFirstCommonByte(preferred, supported []byte) (byte, bool) {
	supportedSet := make(map[byte]struct{}, len(supported))
	for _, v := range supported {
		supportedSet[v] = struct{}{}
	}
	for _, v := range preferred {
		if _, ok := supportedSet[v]; ok {
			return v, true
		}
	}
	return 0, false
}

func JoinSerializers(serializers []string) string {
	return strings.Join(serializers, ",")
}

func ParseSerializers(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	res := make([]string, 0)
	for _, item := range strings.Split(raw, ",") {
		if s := normalizeSerializer(item); s != "" {
			if _, dup := seen[s]; !dup {
				seen[s] = struct{}{}
				res = append(res, s)
			}
		}
	}
	return res
}

func JoinProtocolVersions(versions []byte) string {
	parts := make([]string, 0, len(versions))
	for _, v := range versions {
		parts = append(parts, strconv.Itoa(int(v)))
	}
	return strings.Join(parts, ",")
}

func ParseProtocolVersions(raw string) []byte {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[byte]struct{})
	res := make([]byte, 0)
	for _, item := range strings.Split(raw, ",") {
		if n, err := strconv.ParseInt(strings.TrimSpace(item), 10, 8); err == nil {
			b := byte(n)
			if _, dup := seen[b]; !dup {
				seen[b] = struct{}{}
				res = append(res, b)
			}
		}
	}
	return res
}

func containsString(list []string, target string) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}

func appendUnique(list []string, val string) []string {
	if !containsString(list, val) {
		return append(list, val)
	}
	return list
}
